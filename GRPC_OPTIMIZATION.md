# gRPC 单连接执行路径优化

[当前 unary 执行路径、单连接 256 并发复测与分段耗时](docs/architecture/grpc-unary-single.md)

合并编码与发送存储，减少连接状态交接和 unary 响应的批次等待。
基线为优化开始时的实际工作区，包含此前的四阶段计时设施；before/after 使用相同 release 配置。

## 代码变化

- protobuf 与 gRPC 五字节前缀共用一个 builder；已封装的 typed unary 响应用 GrpcUnary 标识，避免重复封装。
- HTTP/2 帧头保存在发送段内嵌的九字节空间中；payload、发送位置、类别和终帧标记保存在同一发送段，替代逐帧 builder 和双份发送账本。
- caller/handler 准备正常 gRPC 出站 HPACK 数据，已有 connection driver 统一推进写出；连接级 table-size update 保留在 writer。
- 已连接调用直接发布 H2 开流/初始发送；连接和重连期间继续保存 pending calls。
- 完整 gRPC 消息直接移交 payload；客户端 unary 回调在有序解帧路径执行，完成状态直接回收，减少帧事件 Vec 的批次等待。
- 服务端方法解析与查找合并，metadata 转换移到 handler worker；deadline 仍由接收侧形成绝对时间并管理。
- endpoint 清理保留已排队 END_STREAM，待其进入发送序列后完成清理；显式 cancel 保持立即处理。

## Batch 与限额

删除 gRPC 每 8 次提交的批次、32/256 次 continuation 配额、writer 的 command/stream 数量配额、入口队列快照、pending opens 的 1024 上限，以及 reader 的固定帧数/读取字节限额。
Linux iovec 使用系统上限 1024，并只初始化实际使用的槽位。DATA 推进使用对端 max_frame_size。
保留发送字节预算、Tokio 协作预算、streaming/接收队列背压，以及协议窗口、消息/帧大小和并发 stream 约束。

## 验证结果

单连接、16 B 请求/响应、128 个闭环 caller，无业务 delay/deadline；每轮 1,000,000 正式请求、10,000 总预热。三个轮次交错实现和 worker 顺序，各指标分别取中位数。

| C/S workers | before QPS | after QPS | 变化 | before P99 | after P99 |
| --- | ---: | ---: | ---: | --- | --- |
| 2/2 | 92,637 | 107,215 | +15.7% | 2.18 ms | 1.78 ms |
| 8/8 | 116,204 | 128,975 | +11.0% | 2.02 ms | 1.70 ms |

同进程分配计数从 57.34 降到 48.32 次/RPC，分配字节从 8,753 降到 7,783 B/RPC。计数使用 1/1 worker、concurrency=1、100,000 正式请求，统计 client/server 合计。
客户端末帧解析到 unary 交付的平均间隔从约 92–100 µs 降到 0.15–0.16 µs。部分等待转移到读缓冲与跨端交接，完整时间线仍需结合端到端指标判断。
32 次最终对照和定向校验共 24,579,264 次正式请求，错误和预热错误均为 0；另完成两次分配计数运行。
164 个现有库测试、完整 gRPC unary/streaming 双向互通、连接复用、大消息、deadline/cancel、metadata/status 检查通过；release 构建、格式和 diff 检查通过，没有新增 UT。
共享宿主下 8/8 轮次有波动；以上是本轮三次中位数，不能视为所有负载的固定收益。2/2 到 8/8 的吞吐仍约为 1.2 倍，单连接扩展问题未完全解决。

本地原始数据、完整步骤和时间线、基线源码与二进制保存在 `target/verification/grpc-fusion-20261215/`，不随源码提交。
优化前的四阶段诊断见 [GRPC_TIMING_DIAGNOSIS.md](GRPC_TIMING_DIAGNOSIS.md)。

## 256 并发下的 HTTP/2 发送路径

本轮以 `137af9c` 为基线。客户端与服务端共用以下发送机制，不增加常驻任务或公开选项。

- [协议处理](crates/vaelo/src/protocol/http2/connection.rs#L866) 在原有 CAS 下按序生成并提交批次，然后释放协议所有权。提交者看到 socket 正忙且命令积压达到 64 条时可协助推进协议。较小的队列立即唤醒 driver，无需凑满 64 条。每次发布都尝试协助的原型产生了过多小批次。
- [Socket 发送](crates/vaelo/src/protocol/http2/connection/send.rs) 用短临界区交接有序批次，锁外构造 iovec 和写 socket。同一时刻只有一个批次在写。期间发布的批次合并到待发队列，部分写剩余的字节排在它们前面。在写和待发的字节共同计入 256 KiB 软预算，完整帧或头块可跨越预算。写阻塞后由原 driver 等待可写事件。
- [客户端开流](crates/vaelo/src/protocol/http2/connection.rs#L1267) 注册 reader 后，如果是下一个允许发送首次 HEADERS 的流，没有更早的 ready 流且预算充足，就直接组帧。窗口不足或大消息的剩余 DATA 继续使用流调度器。
- [小消息合并](crates/vaelo/src/protocol/http2/connection.rs#L1610) 在完整帧总长不超过 256 B、窗口够用且尾部长度已知时，将帧头和内容复制到同一块连续内存。101 B 请求从两个发送段、四个 iovec 降到各一个。代价是一次小数据复制。大消息仍引用原缓冲区。
- macOS 的向量写容量从 64 增至 1024，和原有 Linux 路径一致。64 位平台的局部 iovec 数组约 16 KiB。没有新增等待或修改帧格式。

### 对照结果

macOS arm64、14 个逻辑 CPU，同进程 loopback，默认 release。单连接 256 个闭环 caller，16 B 请求和响应，无 deadline 或业务延迟。每组预热 10,000，正式 600,000，三轮交错，关闭 profiling，各列独立取中位数。仅调整 iovec 的对照同时放宽了两端上限。

| C/S workers | 实现 | QPS | P99 |
|---|---|---:|---:|
| 2/2 | 基线 | 218,377 | 3.98 ms |
| 2/2 | 仅调整 iovec | 359,156 | 0.993 ms |
| 2/2 | 完整改动 | 366,424 | 0.977 ms |
| 8/8 | 基线 | 232,733 | 2.55 ms |
| 8/8 | 仅调整 iovec | 378,953 | 0.890 ms |
| 8/8 | 完整改动 | 383,831 | 0.863 ms |

基线波动较大，2/2 三轮约 218k–310k QPS。8/8 完整改动比仅放宽 iovec 高约 1.3%，两个变体的吞吐范围有重叠。扩展到 8/8 相比 2/2 仅提升约 4.8%。本机的主要收益来自放宽向量写上限，不能推断 Linux 有同样的提升。

另开 1/97 采样各跑一轮。8/8 下仅调整 iovec 与完整改动的开流到 drain 平均间隔分别为 7.36、0.42 µs，提交到写出为 63.80、67.37 µs。双端合计每 RPC 约 10、2 个 iovec，成功写次数分别为 68,981、68,999（含预热）。合并发送段减少了 iovec 数量，系统调用次数基本持平。新的 write.owner_turn 只计协议处理，write.flush 另计。write.open_streams 包含开流时直接组帧的时间。

低并发与大消息另跑五轮取中位数。16 B、并发 1、2/2 的 P99 从 115.92 变为 105.12 µs，128 KiB、并发 64、8/8 的 P99 从 30.95 变为 31.00 ms。最终对照的 24 次运行和补充检查均无正式或预热错误。原始数据保存在本机 `target/h2-pipeline/verify/` 和 `target/h2-pipeline/extra-*.txt`。

复测时替换两端 worker 数，采样轮追加 `--profile-sample 97`。

```sh
cargo run --offline --release -p vaelo-perf -- --protocol grpc --scenario ping-pong \
  --connections single --client-workers 8 --server-workers 8 --concurrency 256 \
  --payload-size 16 --response-size 16 --warmup 10000 --iters 600000
```
