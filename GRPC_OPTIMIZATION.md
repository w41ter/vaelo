# gRPC 单连接执行路径优化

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
