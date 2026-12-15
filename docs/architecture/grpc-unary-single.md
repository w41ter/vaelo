# gRPC unary 单连接执行模型

当前实现中，每端每连接常驻一个 Reader。写入由首个提交者获得执行权，后来的提交者只入队。H2 负责帧的顺序，TCP 负责字节的顺序。两者可以重叠。下图跟踪已连接、无压缩、成功返回一条消息的调用。

```text
Client                                              Server
Caller × N                                          Reader
  protobuf + gRPC 前缀 + HPACK                        ↑
  OpenStream {headers, body, receiver}                │
       ↓                                              │
H2 commands → 分配 ID → 注册接收方 → 组帧              │
       ↓ 发布后释放 H2                                │
TCP queue → writev ───── HEADERS + DATA(END) ─────────┘
                                                     解帧、顺序解 HPACK
                                                     stream.request 接收 DATA
                                                     完整后立即 spawn
                                                          ↓
                                                     Handler × N
                                                     解码、业务、编码
                                                          ↓ SendComplete
                                                     H2 commands → 组帧
                                                          ↓ 发布后释放 H2
Reader ←──── HEADERS + DATA + trailers(END) ──────── TCP queue → writev
   ↓ 逐帧交给 stream.receiver
校验 grpc-status → 完成 CallContext → 唤醒 caller → 解码并发起下一次
```

## 从调用到返回

1. [提交请求](../../crates/vaelo/src/protocol/grpc/client.rs#L138)。caller 准备好 headers 和 body，已连接时直接移动到 [H2UnaryOpen](../../crates/vaelo/src/protocol/http2/connection.rs#L234)。只有等待建连或重连才把这两块缓冲暂存到 exchange。streaming 保留一次性的 H2StreamHandoff。
2. [获取写入权](../../crates/vaelo/src/protocol/http2/connection.rs#L709)。上轮结束时最多一个活跃流，普通请求尝试内联推进。若有多个活跃流，首提交者把执行权交给一次性 continuation，主动让出一次调度机会，使已就绪的提交者能一起入队。Reader 和 TCP 容量回调也可安排 continuation。无定时器，无最小命令数。并发提示仅影响调度，互斥由 writer_owned 保证。
3. [按序开流](../../crates/vaelo/src/protocol/http2/connection.rs#L1190)。分配奇数 ID，绑定取消通知，在发送首次 HEADERS 前注册 UnaryReceiver。对端并发上限、首帧次序、流控和可用发送容量仍由 H2 管理。只有一个执行者能修改协议状态。
4. [交接写入](../../crates/vaelo/src/protocol/http2/connection.rs#L791)。先把组好的帧发布到 TCP 队列，释放 H2 所有权并复查新命令，然后才写 socket。期间其他提交者可以继续组帧。竞争者入队后的原子交换和释放者的原子交换配对，避免退出时丢失工作。
5. [TCP 发送](../../crates/vaelo/src/transport/tcp/write_queue.rs#L87)。队列按 socket 管理在写和待写缓冲，锁外调用 [H2 的向量写适配器](../../crates/vaelo/src/protocol/http2/connection/send.rs#L100)。部分写的余量排在新数据之前。WouldBlock 由持有发送权的 continuation 等可写，发送预算恢复会通知 H2。TCP 层无需解析 stream ID。
6. [服务端接收](../../crates/vaelo/src/protocol/http2/connection/reader.rs#L201)。Reader 同步解帧。PeerOpen、PeerEnd 先入命令队列，保证快速 handler 的响应不会超过开流事件。挂起的 unary 请求由对应 stream 持有。消息完整且收到 END_STREAM 时[立即发布 handler](../../crates/vaelo/src/protocol/http2/server.rs#L103)，不等待同一次 read 的其他帧。未完成请求的 deadline 由 Reader 统一等待，reset 和 retire 同时清理登记。普通 HTTP 和 streaming 继续使用各自的接收队列。
7. [写回响应](../../crates/vaelo/src/protocol/http2/connection.rs#L2129)。handler 执行 protobuf 解码、服务方法与编码。SendComplete 复用相同的 H2 和 TCP 写路径，无需分配新 ID。
8. [完成调用](../../crates/vaelo/src/protocol/grpc/client.rs#L786)。Reader 直接持有响应接收对象，逐帧处理 headers、body 与 trailers。成功需要最终 grpc-status。完成时清除取消绑定并唤醒 caller。GOAWAY 在通知重试方之前将连接切换到 draining。

## 设计取舍

- H2 和 bRPC 均移除了显式 consume_budget。H2 读取在 socket readiness、控制通知和 deadline 处等待。逐帧解析没有 await。
- [HPACK](../../crates/vaelo/src/protocol/http2/hpack/mod.rs#L171) 的动态表跨流共享，仍由 Reader 按 wire order 更新。每个解码器最多复用一个连续且不超过 256 B 的完整头块，逐字节相等才命中。插入和表大小变更会清空缓存，包含 NeverIndexed 字段的块不写入缓存。命中时克隆结果，调用方可独立修改。频繁变化的 metadata 会降低命中率。
- 取消了读取后的事件批次、ready 列表和常驻写 driver。一次 readv 可以取回多个帧，一次 writev 可以发送已就绪的多个流。两者都不需要等待凑满。
- 试过每次抢到所有权都同步推进。8/8、25 万正式请求、1 万预热、1/97 采样时，两端累计成功写入 157,152 次，旧版 30,251 次，吞吐从约 37.4 万降至 8.8 万 QPS。这是采用多流 continuation 的原因。采样轮只用来分析机制。

## 单连接复测

基线为 `36434e9`。本机 macOS，默认 release，同进程两个 Tokio runtime，loopback，固定一条 TCP 连接。256 个闭环 caller，请求和响应 payload 各 16 B，无业务延迟、无超时。每轮预热 10,000，正式 600,000，关闭采样，前后版本交错各三轮。C/S 为两端 worker 数，各列独立取中位数。

| C/S | 改造前 QPS | 改造后 QPS | 变化 | 前 P99 ms | 后 P99 ms |
|---|---:|---:|---:|---:|---:|
| 2/2 | 346,842 | 456,073 | +31.5% | 1.020 | 1.030 |
| 8/2 | 309,127 | 395,154 | +27.8% | 1.150 | 1.010 |
| 2/8 | 326,622 | 388,429 | +18.9% | 1.020 | 1.080 |
| 8/8 | 376,661 | 429,236 | +14.0% | 0.911 | 0.762 |

同配置吞吐都提高了。**单连接扩展性仍未解决**。改造后 8/8 比 2/2 的中位吞吐低 5.9%，P99 低约 26%。2/2 三轮约 414k–481k，8/8 约 418k–434k，区间重叠。两端共享 CPU，无法据此推断独立部署或 Linux 上的收益。

低并发与大消息另做三轮交错对照。2/2、并发 1、16 B 每轮 30,000 次，QPS 从 12,744 到 12,991，P99 从 99.88 到 102.17 µs。8/8、并发 64、双向 128 KiB 每轮 6,000 次，QPS 从 2,782 到 2,719（−2.2%），P99 从 27.69 到 28.56 ms。36 轮正式和预热错误均为零。本地原始结果在 `target/unary-review/{base,after}-*.txt`。

```sh
cargo run --offline --release -p vaelo-perf -- --protocol grpc --scenario ping-pong \
  --connections single --client-workers 8 --server-workers 8 --concurrency 256 \
  --payload-size 16 --response-size 16 --warmup 10000 --iters 600000
```

## 8/8 的额外开销

另开 1/97 采样各跑一轮，配对得到每组 6,185 条完整时间线。以下为改造后的平均墙钟间隔，单位 µs。写入次数含预热。采样会影响调度，结论需再用无采样实验验证。

| 区间 | 2/2 | 8/8 |
|---|---:|---:|
| 客户端发布 → 开流 | 72.44 | 31.17 |
| 请求写出 → 服务端读到末帧所在缓冲 | 52.49 | 109.94 |
| 服务端 read → 末帧处理到交付点 | 47.43 | 79.47 |
| 末帧交付点 → handler 发布 | 0.17 | 0.24 |
| handler 发布 → 开始执行 | 72.31 | 9.52 |
| 服务端响应发布 → 开始组帧 | 66.41 | 27.72 |
| 响应写出 → 客户端读到末帧所在缓冲 | 55.33 | 157.57 |
| 客户端 read → 末帧处理到交付点 | 46.25 | 111.49 |
| 完成通知准备好 → caller 恢复 | 72.35 | 8.64 |

8/8 的 handler 和 caller 排队合计少了约 126.5 µs。两次写出到对端 read 合计多了约 159.7 µs，两个 read 到交付点合计又多了约 97.3 µs。后两项包含处理前序帧、线程抢占和对端等调度等时间，不能归因于纯网络延迟。

双端成功写入合计从 21,980 增至 70,109 次，每次写入平均承载的单向消息约从 55.5 降到 17.4 条（按 2 × 610,000 估算，含少量控制帧）。服务端单帧 handle 的采样均值从 0.50 增到 0.98 µs，其中每次 dispatch 从 0.23 增到 0.62 µs。下一步建议分开验证两个问题。首先在 TCP 层记录每次取得写入权到 writev 时新增的数据量，确认能否在系统调用前顺带发送已就绪的数据。其次拆开 Reader 中 handler 的任务分配与唤醒耗时，确认线程竞争对逐帧交付的影响。保留单连接和逐请求分发。

---

## 历史记录（改造前）

以下为旧版路径。源码行号请在 `36434e9` 查看。

基于 `36434e9`，只看 Vaelo gRPC 已建连、无压缩、无超时、成功返回一条消息的路径。C/S 分别为客户端和服务端的 Tokio worker 数。下文固定一个 channel、一条 TCP 连接。

[run_client_tasks](../../perf/runner/src/main.rs) 启动 256 个 caller。[run_ping_pong](../../perf/runner/src/main.rs) 每次等 echo 返回并校验后才发下一个请求。总在途最多 256，`window` 不参与。稳定满载时，QPS 约等于 256 除以平均往返秒数。要把吞吐翻倍，平均往返时间就要大致减半。

```text
客户端 runtime                                      服务端 runtime
256 个 caller
    ↓ OpenStream
按序开流、组帧 → 有序写 ─── HEADERS + DATA(END) ──→ 一个 reader 解帧
                                                      ↓ events → pending → ready
                                                    每 RPC 一个 handler
                                                      ↓ SendComplete
一个 reader 逐帧回调 ←── HEADERS + DATA + trailers ── 有序写 ← 组帧
    ↓ 唤醒对应 caller                     (END)
解码、校验、下一次调用
```

同一端的读、协议组帧、socket 写可以重叠。每个阶段内部仍按连接串行推进，执行它们的 worker 可以变化。增加 worker 能让更多 caller 和 handler 同时运行，也能减少读写任务等调度的时间。若某个串行阶段持续忙碌，其他 worker 只能等待它交付下一批结果。

### 按执行者跟踪一次请求

1. **客户端 caller 准备请求。** [echo_once](../../perf/runner/src/main.rs) 创建 EchoRequest，调用 channel.call。[start_owned](../../crates/vaelo/src/client/grpc.rs) 选 endpoint，把 5 字节 gRPC 前缀和 protobuf 写进同一 builder，申请 CallContext，生成 CallToken。[submit_unary](../../crates/vaelo/src/protocol/grpc/client.rs) 准备 HPACK 请求头，查连接，申请 GrpcUnaryExchange。计时点 `submitted` 在这里，已经越过请求编码和连接查找。

2. **客户端 caller 交给 writer。** [GrpcConnection::submit](../../crates/vaelo/src/protocol/grpc/client.rs) 已连接时直接发布 OpenStream，建连或重连时才走 pending 提交链。[drive_published](../../crates/vaelo/src/protocol/http2/connection.rs) 通常通知 driver。若 socket 正忙且命令积压至少 64 条，提交者也可尝试取得协议所有权。调用方随后等待 token。发布成功只说明入队，尚未分配 stream ID。

3. **客户端开流和组帧。** [try_drive](../../crates/vaelo/src/protocol/http2/connection.rs) 用 CAS 独占协议状态。[service_pending_opens](../../crates/vaelo/src/protocol/http2/connection.rs) 按对端 SETTINGS 分配奇数 stream ID 并建表。本地服务 [max_concurrent_streams](../../crates/vaelo/src/server/http/mod.rs) 默认未设置，开流处按 u32::MAX 处理。[driver_opened](../../crates/vaelo/src/protocol/grpc/client.rs) 装上取消回调，取出初始发送内容。注册 reader 后，如果没有更早的 ready 流、首帧顺序正确且有预算，立即 [drain_stream](../../crates/vaelo/src/protocol/http2/connection.rs)，否则排队。窗口足够、尾部长度已知且完整帧合计不超过 256 B 时，可把帧头和内容复制到一个连续发送段。

4. **客户端写 socket。** [drive_owned](../../crates/vaelo/src/protocol/http2/connection.rs) 按序提交批次，释放协议所有权，再 [write_batches](../../crates/vaelo/src/protocol/http2/connection/send.rs)。下一批可同时组帧。每次只有一个写入者，部分写的余量排在后续批次之前。在写和待写共享 256 KiB 软预算。macOS 和 Linux 每次最多 1024 个 iovec，无需等满。批次中某条流的末段被本地 socket 接受时记为 `written`。

5. **服务端 reader 收请求。** [read_batch](../../crates/vaelo/src/protocol/http2/connection/reader.rs) 处理控制命令和接收额度，[read_available](../../crates/vaelo/src/protocol/http2/connection/reader.rs) 解析已有数据、向量读、再解帧。HEADERS 经 HPACK 解码产生 Accepted，DATA 产生 Stream 事件。reader 将连接状态变更通过 ReadBatch 交给 writer，再把事件批次交给同一任务里的 [read_and_dispatch](../../crates/vaelo/src/protocol/http2/server.rs)。

6. **服务端 reader 组装并分发。** [PendingRequest](../../crates/vaelo/src/protocol/grpc/server.rs) 解析方法与 deadline，按 ID 暂存，接收 DATA 并检查消息边界和 END_STREAM。即使请求头和数据同批到达，也要先遍历事件，完整请求放入 ready，整批事件处理结束才 [逐个 spawn_service](../../crates/vaelo/src/protocol/http2/server.rs)。因此末帧解析到 request_ready、request_ready 到 handler_published、发布到首次 poll 是三个不同的等待区间。

7. **服务端 handler 执行。** [spawn_service](../../crates/vaelo/src/protocol/http2/server.rs) 每请求 tokio::spawn，任务内 Box::pin 并逐次 poll 捕获 panic。[handle_unary_request](../../crates/vaelo/src/protocol/grpc/server.rs) 转换 metadata，[handle_call](../../crates/vaelo/src/protocol/grpc/server.rs) 从池中取执行状态，驱动服务方法、请求解码和响应编码，同时处理取消与超时。`response_ready` 在服务调用完成之后。

8. **服务端 handler 交给 writer。** [send_response](../../crates/vaelo/src/protocol/grpc/server.rs) 复用已经封装的 GrpcUnary，准备响应头和含 grpc-status 的 trailers，调用 send_complete_encoded。[send_direct](../../crates/vaelo/src/protocol/http2/connection.rs) 发布 SendComplete。writer 处理命令、排 ready、按流控及帧大小组帧、向量写，流程与第 3、4 步共用，省去本地开流。业务失败可以只发带状态的终止 HEADERS。

9. **客户端 reader 完成调用。** [emit → deliver](../../crates/vaelo/src/protocol/http2/connection/reader.rs) 对带 driver 的流直接执行 [driver_event](../../crates/vaelo/src/protocol/grpc/client.rs)。[receive](../../crates/vaelo/src/protocol/grpc/client.rs) 分别处理响应头、消息与最终状态。收到 DATA 还不能判定成功。[complete](../../crates/vaelo/src/protocol/grpc/client.rs) 清除取消关联，将结果和 metadata 写入 CallContext 并唤醒 caller。[CallHandle::poll](../../crates/vaelo/src/client/call.rs) 恢复后解码 protobuf，返回给 echo_once。

### 单连接复测

本机 macOS、同进程 loopback、双 runtime、默认 release。假设请求和响应 payload 各 16 B，业务无延迟。原版 runner 关闭采样，四组交错各跑三轮，共 720 万正式请求，正式和预热错误均为零。各列独立取中位数。

| C/S | QPS | 三轮范围（千 QPS） | 平均延迟 µs | P99 ms |
|---|---:|---:|---:|---:|
| 2/2 | 342,626 | 329–350 | 747 | 1.04 |
| 8/2 | 306,951 | 306–307 | 833 | 1.19 |
| 2/8 | 321,478 | 314–323 | 796 | 1.08 |
| 8/8 | 380,675 | 375–382 | 671 | 0.923 |

相对 2/2，只加客户端降 10.4%，只加服务端降 6.2%，一起加提升 11.1%。任一侧独立加 worker 都没有提高吞吐。两端共享 CPU，macOS runner 缺少分端 worker CPU 数据，仅凭此结果无法认定某一个线程已跑满。

复测时替换两端 worker 数。原始输出在本机 `target/unary-review/single/`。

```sh
cargo run --offline --release -p vaelo-perf -- --protocol grpc --scenario ping-pong \
  --connections single --client-workers 2 --server-workers 2 --concurrency 256 \
  --payload-size 16 --response-size 16 --warmup 10000 --iters 600000
```

### 加 worker 后，时间省在哪里，又花在哪里

以下单独分析[当前发送实现的历史采样轮](../../GRPC_OPTIMIZATION.md#256-并发下的-http2-发送路径)。从本机 `target/h2-pipeline/verify/current-{2,8}-3.txt` 按 stream ID 配对两端事件，每组一轮，采样 1/97，各 6,185 条完整时间线。表中为同一请求相邻边界的平均间隔，单位 µs。起点在请求编码之后，终点在 caller 解码之后。采样会扰动调度，不能用此表精确分摊上面复测的差值。

| 区间 | 2/2 | 8/8 |
|---|---:|---:|
| 客户端 submitted → opened | 21.6 | 34.1 |
| opened → encoded | 0.4 | 0.7 |
| encoded → written | 26.3 | 32.7 |
| 请求 written → 服务端 socket_read | 87.9 | 98.6 |
| socket_read → decoded | 51.4 | 51.5 |
| decoded → request_ready | 60.1 | 74.4 |
| request_ready → handler_published | 15.3 | 22.5 |
| handler_published → handler_started | 55.1 | 44.0 |
| handler_started → response_ready | 0.9 | 2.4 |
| response_ready → 响应 written | 43.5 | 50.4 |
| 响应 written → 客户端 socket_read | 169.5 | 141.2 |
| socket_read → decoded | 135.3 | 115.4 |
| decoded → completion_ready | 0.3 | 0.5 |
| completion_ready → caller_resumed | 43.7 | 11.1 |
| caller_resumed → caller_decoded | 0.1 | 0.2 |
| **合计** | **711.4** | **679.7** |

handler 和 caller 两段调度等待合计从 98.8 降到 55.1 µs。与此同时，客户端提交到写出增加约 19 µs，服务端末帧处理完到发布 handler 增加约 21 µs。两项加起来几乎抵消了调度收益。响应写出到客户端处理完末帧缩短约 48 µs，仍占 8/8 时间线的 38%。

[读计时点](../../crates/vaelo/src/protocol/http2/connection/reader.rs) 把一次成功向量读的时间赋给该批解析出的终止帧。`written → socket_read` 包括内核传输、对端 reader 处理上一批和等调度的时间。`socket_read → decoded` 包括同批排在前面的帧、回调和 [逐帧协作让出](../../crates/vaelo/src/protocol/http2/connection/reader.rs)。这些都是墙钟间隔，不能当作纯网络延迟或单帧 CPU 成本。

### 下一步最值得验证的三处

1. **客户端 reader 能否更早读下一批。** 8/8 每次往返在响应写出到末帧处理完之间平均花 257 µs。先按连接统计连续两次 read 的间隔、每批帧数、批内末帧位置、协作让出次数和恢复耗时，区分等待可读与处理上一批。若延迟随帧位置和让出次数明显增加，再试按小组消耗协作预算，保留公平性，检查同 runtime 的其他任务 P99。
2. **服务端能否让完整请求更早进入调度。** 8/8 的 decoded → handler_published 约 97 µs，handler 本身仅约 2.4 µs。先试在遍历 events 时分小批发布 ready，观察后半段 22.5 µs。要覆盖前半段 74.4 µs，还要让 reader 分段交付事件。分别验证 ReadBatch 在 SendComplete 之前生效、同流 reset、取消和 deadline，避免在 reader 内执行用户代码。
3. **客户端开流前的等待。** 8/8 的 submitted → opened 约 34 µs，而 opened → encoded 不到 1 µs。记录发布时队列深度、driver 唤醒到获得协议所有权的时间、生产者协助成功率和每次写入的流数。用这些数据判断是否值得合并通知或调整协助阈值。缩小批次时同步看写调用数，防止排队缩短却损失吞吐。

每次只改变一个变量，以关闭采样后的单连接 QPS 和 P99 判定收益。另跑采样验证目标区间，再用并发 1 和大消息检查回退。
