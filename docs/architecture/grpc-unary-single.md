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
7. [写回响应](../../crates/vaelo/src/protocol/http2/connection.rs#L2131)。handler 执行 protobuf 解码、服务方法与编码。SendComplete 复用相同的 H2 和 TCP 写路径，无需分配新 ID。
8. [完成调用](../../crates/vaelo/src/protocol/grpc/client.rs#L784)。Reader 直接持有响应接收对象，逐帧处理 headers、body 与 trailers。成功需要最终 grpc-status。完成时清除取消绑定并唤醒 caller。GOAWAY 在通知重试方之前将连接切换到 draining。

## 设计取舍

- H2 和 bRPC 均移除了显式 consume_budget。H2 读取在 socket readiness、控制通知和 deadline 处等待。逐帧解析没有 await。
- [HPACK](../../crates/vaelo/src/protocol/http2/hpack/mod.rs#L167) 的动态表跨流共享，仍由 Reader 按 wire order 更新。每个解码器最多复用一个连续且不超过 256 B 的完整头块，逐字节相等才命中。插入和表大小变更会清空缓存，包含 NeverIndexed 字段的块不写入缓存。命中时共享只读存储，修改时按需复制。频繁变化的 metadata 会降低命中率。
- 取消了读取后的事件批次、ready 列表和常驻写 driver。一次 readv 可以取回多个帧，一次 writev 可以发送已就绪的多个流。两者都不需要等待凑满。
- 试过每次抢到所有权都同步推进。8/8、25 万正式请求、1 万预热、1/97 采样时，两端累计成功写入 157,152 次，旧版 30,251 次，吞吐从约 37.4 万降至 8.8 万 QPS。这是采用多流 continuation 的原因。采样轮只用来分析机制。

## Reader 优化与 worker 梯度

以 `6a2f99d` 为基线。本机 macOS，14 个逻辑 CPU，默认 release，同进程 loopback，固定一条 TCP 连接。两端各用独立 Tokio runtime。请求和响应 payload 各 16 B，256 个闭环 caller，无 deadline 和业务延迟。每轮预热 10,000 次，正式 400,000 次。关闭采样，每轮打乱 worker 顺序、交错前后版本，各列独立取三轮中位数。

| C/S | 原 QPS | 新 QPS | 变化 | 原 P99 µs | 新 P99 µs | 新 QPS 范围（千） |
|---|---:|---:|---:|---:|---:|---:|
| 1/1 | 191,358 | 208,794 | +9.1% | 1980 | 1590 | 200–212 |
| 2/2 | 395,462 | 461,085 | +16.6% | 1120 | 952 | 426–472 |
| 3/3 | 430,748 | 453,233 | +5.2% | 924 | 876 | 450–454 |
| 4/4 | 438,271 | 508,001 | +15.9% | 859 | 850 | 507–515 |
| 5/5 | 427,209 | 503,609 | +17.9% | 768 | 761 | 503–504 |
| 6/6 | 430,386 | 506,780 | +17.8% | 778 | 704 | 503–508 |
| 7/7 | 431,213 | 505,635 | +17.3% | 739 | 697 | 503–509 |
| 8/8 | 431,465 | 508,574 | +17.9% | 756 | 716 | 493–511 |

8/8 相比 2/2 的增幅从 9.1% 变为 10.3%。4/4 到 8/8 仅增加 0.1%，P99 从 850 µs 降至 716 µs。主要收益是提高了单连接吞吐上限。8/8 两端合计 16 个 worker，超过本机逻辑 CPU 数，不能据此推断两台独立主机的扩展性。

另测两组边界条件，各跑三轮。2/2、并发 1、16 B（预热 2,000 次，正式 20,000 次）从 13,181 降到 13,069 QPS（−0.8%），P99 从 121 升到 128 µs。8/8、并发 64、双向 128 KiB（预热 600 次，正式 6,000 次）从 2,810 降到 2,750 QPS（−2.1%），P99 从 29.21 降到 27.56 ms。两组前后吞吐范围均重叠，仍需更长测试确认是否有回退。

复现 8/8 主测试可运行以下命令，改变两端 worker 数即可复测其他行。

```sh
cargo run --offline --release -p vaelo-perf -- --protocol grpc --scenario ping-pong --connections single --client-workers 8 --server-workers 8 --concurrency 256 --payload-size 16 --response-size 16 --warmup 10000 --iters 400000
```

### 执行路径的变化

- [流控记账](../../crates/vaelo/src/protocol/http2/connection/reader.rs#L793)。unary 接收方在 Reader 上同步消费 DATA，直接按剩余流窗口判断何时更新。省去每帧按 ID 获取连接和 stream、增加和释放两个资源引用、跨线程发布流级额度的工作。streaming 仍在释放 DATA 时归还额度。两类请求共用连接计数，避免各自未达到阈值时推迟 WINDOW_UPDATE。
- [HPACK 头块](../../crates/vaelo/src/protocol/http2/hpack/mod.rs#L88)。相同头块命中解码缓存时只克隆资源句柄，第一次修改共享内容时才复制。动态表仍按连接顺序更新。频繁改变请求头、携带超时或自定义 metadata 时，收益可能较小。
- [客户端完成通知](../../crates/vaelo/src/transport/inflight.rs#L170)。每个 unary exchange 只绑定一次取消句柄。协议正常完成时，在发布结果的同一把锁下取走取消通知，不再单独加锁清理。超时或主动取消先赢得完成权时，仍然触发一次协议取消。

### 为什么选择这三处

基线临时加了 1/97 采样，单连接 60 万次正式请求，每组一轮。下表是采样墙钟均值，包含调度和计时开销，短操作不宜当作精确的单条指令耗时。流控数据合并了两端。

| 操作 | 2/2 ns | 8/8 ns |
|---|---:|---:|
| 服务端克隆 session 句柄 | 36 | 64 |
| 服务端分配 stream | 102 | 119 |
| 服务端设置远端结束标记 | 23 | 26 |
| 服务端 spawn_service 调用 | 238 | 584 |
| 客户端更新完成状态和取出 waiter | 82 | 126 |
| 客户端释放连接活跃计数 | 38 | 67 |
| 客户端唤醒 waiter | 97 | 306 |
| DATA 释放时归还额度 | 95 | 199 |

发布任务和唤醒的时间随 worker 数明显上升。实验中把客户端唤醒从 LIFO 换成普通 wake、将 writer 所有权标记单独按 128 B 对齐、取消 unary 注册时的 Reader 通知、将服务端 PendingRequest 内联到每个接收流，都没有稳定改善 8/8 吞吐。保留原调度与布局。单次原子操作的测量无法证明或排除其他位置的缓存行竞争。

TCP 单独测试了 writev 前再次加锁合并新到的缓冲。在仅含初版流控优化的实验上，8/8 无采样两轮约 459k、474k QPS，同阶段未加锁约 465k、467k。收益不明确，未增加这次锁操作。TCP 仍在一次发送结束后收集积压数据，没有固定凑批阈值或新选项。

### 优化后仍有的开销

另开 1/97 采样，预热 10,000 次，正式 600,000 次。下表为单轮 8/8 的采样均值，部分操作包含在帧处理内，耗时不能相加。

| 操作 | 原 ns | 新 ns |
|---|---:|---:|
| 服务端处理帧 | 983 | 770 |
| 服务端 HPACK | 405 | 94 |
| 服务端派发 | 625 | 564 |
| 客户端处理帧 | 666 | 551 |
| 客户端 HPACK | 194 | 141 |
| 客户端完成调用 | 557 | 496 |

同轮两端累计成功写入从 66,397 次降到 41,314 次，平均每次提交的 iovec 数从约 18 增至 29。TCP 代码未改，写入聚合程度也会随上游生产节奏变化。优化后 2/2 平均每次提交约 56 个 iovec，服务端派发和客户端完成分别耗时 251 和 236 ns。下一步可固定一端的 worker 数，分别看另一端的调度开销和写入次数。

## 上一轮单连接复测（36434e9 → 6a2f99d）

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

## 上一轮 8/8 的额外开销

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
