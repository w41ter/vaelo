# gRPC 单连接四阶段计时

当前源码基线 `2eb7ebe4e027a900b0e79bd7705d8b8d72853e83`。
单连接；16 B 请求/响应；128 个闭环 caller；无业务 delay、无 deadline；
client/server 独立 Tokio runtime，同进程 loopback；默认 patched-tokio、release。
每轮 1,000,000 正式请求、10,000 次总预热；2/2、8/8 各三轮，交错 worker 与采样顺序。
计时从预热结束后开始，正式请求全部完成后停止；每个步骤在每个线程每 97 次采样，
完整时间线对 stream 序号每 97 个采样。所有记录使用同进程单调时钟，没有增加 wire metadata。

## 吞吐与采样开销

| C/S workers | profile off QPS | profile 97 QPS | profile QPS 变化 | 采样 Avg µs | 采样 P99 µs | client CPU 核 | server CPU 核 | 完整 traces |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2/2 | 91,864 | 89,515 | -2.6% | 1427.333 | 2364.227 | 1.874 | 1.797 | 30927 |
| 8/8 | 117,404 | 114,238 | -2.7% | 1117.610 | 2022.472 | 2.914 | 2.800 | 30927 |

## 四阶段总览

| 阶段 | 2/2 平均 µs | 8/8 平均 µs |
| --- | ---: | ---: |
| client writer：提交到写出 | 89.889 | 196.553 |
| server read：read 返回到 handler 发布 | 277.376 | 317.676 |
| server write：响应 ready 到写出 | 109.573 | 224.339 |
| client read：read 返回到完成通知 ready | 142.133 | 145.988 |
| 两次写出到对端 read 返回 | 332.503 | 163.320 |
| handler 与 caller 排队 | 483.128 | 59.826 |

总览另有业务执行及 caller 响应解码，见下面完整时间线。
worker 增多主要缩短 handler 与 caller 排队，约 483 -> 60 µs；
client writer 总间隔约 90 -> 197 µs，server writer 约 110 -> 224 µs，
连接内开流、ready stream 排队和写批次等待没有随 worker 数减少。
两側直接的 drain -> 编码完成均约 3.2 µs；业务执行仅约 2.6 -> 3.5 µs。
因此，本场景的大头是连接工作推进和批次/调度间隔，不能用单条 protobuf 或 HPACK 编码解释。
这些间隔含其他请求的执行和线程抢占；本轮没有将 kernel readiness 与 Tokio 调度进一步分摊。
三轮 h2.write_would_block 与 h2.flow_blocked 均未发生，未观察到 socket 写满或 DATA 流控停顿。
现有 H2 事件计数包含 warmup；上述零计数覆盖预热与正式区间。
同一埋点版本关闭 profiling，2/2 三轮 QPS 为 91,864 / 94,137 / 79,013，
8/8 为 117,404 / 118,474 / 116,697；共享宿主 load 约 60，2/2 第三轮有明显波动。
本报告按三轮中位数比较，不将差值视为严格隔离 CPU 下的固定上限。

所有表格分别取三轮对应指标的中位数；P99 是每轮 P99 的中位数。
profile off 使用同一埋点二进制，关闭计时和现有 profiling；这不是未改源码的性能基线。
CPU 核是 runner 按正式区间采集的 worker CPU 合计；各轮 host load 见 results.json。

## 单请求时间线

下表每段都对同一组完整 traces 计算。每轮各段平均数之和严格等于全程平均数；
三轮分别取中位数后不要求表内各行相加仍等于全程中位数。单位均为 µs。

| 阶段间隔 | 2/2 Avg | 8/8 Avg | 2/2 P99 | 8/8 P99 |
| --- | ---: | ---: | ---: | ---: |
| client：提交到发布 OpenStream | 0.326 | 0.675 | 0.695 | 3.325 |
| client：OpenStream 发布到开流 | 47.922 | 79.717 | 286.920 | 317.568 |
| client：开流到 stream drain | 14.687 | 49.668 | 68.556 | 178.252 |
| client：drain 到完整编码 | 3.267 | 3.213 | 8.521 | 7.611 |
| client：编码完成到交给内核 | 23.686 | 63.307 | 78.827 | 201.478 |
| 请求：client 写出到 server read 返回 | 192.982 | 99.932 | 757.647 | 453.486 |
| server：read 返回到末帧解析完成 | 80.173 | 81.955 | 339.363 | 414.336 |
| server：末帧解析到 gRPC 请求 ready | 139.203 | 164.372 | 303.324 | 340.991 |
| server：ready 到 handler 发布 | 58.001 | 71.487 | 145.835 | 159.863 |
| server：handler 发布到首次执行 | 295.747 | 46.078 | 910.788 | 120.987 |
| server：handler 首次执行到响应 ready | 2.591 | 3.494 | 7.020 | 9.588 |
| server：响应 ready 到发布写命令 | 0.895 | 1.209 | 1.842 | 2.520 |
| server：写命令发布到 stream drain | 79.658 | 129.604 | 572.963 | 535.957 |
| server：drain 到完整编码 | 3.253 | 3.179 | 7.345 | 8.225 |
| server：编码完成到交给内核 | 25.768 | 90.347 | 90.491 | 242.027 |
| 响应：server 写出到 client read 返回 | 142.003 | 62.310 | 746.891 | 322.206 |
| client：read 返回到末帧解析完成 | 60.505 | 51.283 | 373.822 | 298.057 |
| client：末帧解析到 trailer deliver | 80.706 | 93.695 | 185.893 | 183.152 |
| client：trailer deliver 到完成通知 ready | 0.923 | 1.009 | 1.924 | 1.936 |
| client：完成通知 ready 到 caller 恢复 | 193.075 | 13.748 | 842.985 | 159.349 |
| client：caller 恢复到响应解码完成 | 0.553 | 0.830 | 1.335 | 2.485 |
| 采样请求全程 | 1427.333 | 1117.610 | 2364.227 | 2022.472 |

`written`：末帧全部字节被成功的 try_write_vectored 返回覆盖。
`socket_read`：读取到末帧完整字节的 read 系统调用返回；`decoded`：该 HTTP/2 末帧处理完成。
写出到对端 read 的间隔包括 kernel/loopback、readiness、reader 调度以及读取前处理已有工作，不能直接叫网络延迟。
read 到 decoded 包括该次 read 中前序帧、缓冲区剩余批次、协作让出及线程被抢占。
decoded 到 request_ready/deliver 包括批次后续帧解析与前序事件处理。
handler 发布到首次执行包括 task 发布、排队/唤醒/首次 poll，以及业务 future 的构造和 Box 分配。
写命令到 drain 包括连接命令排队、owner 获取及其他连接工作；编码到写出包括剩余批次工作、flush 和可能的 socket 等待。
所有差值保留符号；对端可能在 write syscall 返回前已读取，极少数负值不截断，数量见 timeline.csv。

## 每个步骤的执行耗时

单次 Avg 为作用域 elapsed；每 RPC 为 Avg × 正式区间调用次数 / 1,000,000。
父作用域包含子作用域，因此下面各行不能相加。elapsed 包含线程被抢占时间，不是函数纯 CPU 时间。
`read.batch`、`read.readiness_wait`、`write.driver_wait`、`write.writable_wait` 含等待，
按连接/批次采样，不能直接作为每个 RPC 的关键路径等待；关键路径应看上面的时间线。

| 角色 / 步骤 | 2/2 单次 Avg µs | 8/8 单次 Avg µs | 2/2 µs/RPC | 8/8 µs/RPC |
| --- | ---: | ---: | ---: | ---: |
| client.read.available | 50.663 | 74.149 | 3.581 | 3.694 |
| client.read.batch | 66.984 | 74.620 | 8.511 | 5.810 |
| client.read.commands | 1.239 | 1.150 | 0.567 | 0.550 |
| client.read.complete | 0.464 | 0.813 | 0.464 | 0.813 |
| client.read.coop_wait | 0.091 | 0.098 | 0.037 | 0.046 |
| client.read.credits | 0.090 | 0.094 | 0.039 | 0.044 |
| client.read.deliver | 0.991 | 1.160 | 2.973 | 3.481 |
| client.read.frame_decode | 0.141 | 0.133 | 0.441 | 0.412 |
| client.read.frame_handle | 0.935 | 0.904 | 2.804 | 2.713 |
| client.read.grpc_receive | 0.695 | 0.844 | 2.085 | 2.531 |
| client.read.hpack | 1.030 | 0.912 | 2.061 | 1.824 |
| client.read.protobuf_decode | 0.378 | 0.583 | 0.378 | 0.583 |
| client.read.publish_meta | 0.086 | 0.078 | 0.305 | 0.280 |
| client.read.readiness_wait | 15.546 | 3.997 | 4.713 | 1.608 |
| client.read.reserve | 0.404 | 0.536 | 0.062 | 0.059 |
| client.read.syscall | 4.005 | 5.844 | 0.547 | 0.612 |
| client.write.commands | 1.329 | 4.107 | 0.418 | 0.428 |
| client.write.connection_lookup | 0.354 | 0.501 | 0.354 | 0.501 |
| client.write.consume | 1.194 | 2.086 | 0.348 | 0.272 |
| client.write.context_alloc | 0.227 | 0.253 | 0.227 | 0.253 |
| client.write.control_frames | 0.065 | 0.075 | 0.021 | 0.008 |
| client.write.data_frames | 1.055 | 0.930 | 1.055 | 0.930 |
| client.write.driver_wait | 72.886 | 46.369 | 4.996 | 1.942 |
| client.write.exchange_alloc | 0.253 | 0.312 | 0.253 | 0.312 |
| client.write.flush | 11.153 | 20.019 | 3.520 | 2.026 |
| client.write.frame_encode | 0.695 | 0.592 | 1.391 | 1.185 |
| client.write.grpc_prepare | 1.516 | 1.777 | 1.516 | 1.777 |
| client.write.header_frames | 0.641 | 0.621 | 0.641 | 0.621 |
| client.write.hpack | 1.419 | 1.473 | 1.419 | 1.473 |
| client.write.iov_build | 0.368 | 0.440 | 0.109 | 0.058 |
| client.write.open_streams | 1.283 | 4.624 | 0.819 | 0.953 |
| client.write.owner_acquire | 0.081 | 0.084 | 0.090 | 0.104 |
| client.write.owner_turn | 28.523 | 69.367 | 8.971 | 7.154 |
| client.write.protobuf_encode | 0.341 | 0.394 | 0.341 | 0.394 |
| client.write.ready_streams | 11.730 | 33.690 | 3.689 | 3.580 |
| client.write.reap_streams | 0.722 | 1.787 | 0.227 | 0.188 |
| client.write.submit_drain | 7.096 | 2.125 | 7.074 | 1.815 |
| client.write.submit_queue | 7.884 | 2.051 | 7.884 | 2.051 |
| client.write.syscall | 10.321 | 12.823 | 3.010 | 1.656 |
| server.read.available | 116.753 | 184.403 | 4.368 | 4.808 |
| server.read.batch | 87.916 | 122.566 | 8.273 | 5.638 |
| server.read.commands | 1.723 | 2.348 | 0.352 | 0.279 |
| server.read.coop_wait | 0.085 | 0.086 | 0.017 | 0.010 |
| server.read.credits | 0.101 | 0.109 | 0.021 | 0.012 |
| server.read.dispatch | 6.037 | 19.295 | 0.628 | 0.874 |
| server.read.frame_decode | 0.153 | 0.146 | 0.319 | 0.301 |
| server.read.frame_handle | 1.854 | 2.091 | 3.709 | 4.182 |
| server.read.grpc_receive | 0.411 | 0.414 | 0.411 | 0.414 |
| server.read.hpack | 2.777 | 3.149 | 2.777 | 3.149 |
| server.read.publish_meta | 0.261 | 0.342 | 0.053 | 0.034 |
| server.read.readiness_wait | 33.676 | 5.385 | 3.710 | 0.347 |
| server.read.reserve | 0.479 | 0.540 | 0.037 | 0.035 |
| server.read.route | 1.293 | 1.296 | 1.293 | 1.296 |
| server.read.syscall | 5.072 | 6.877 | 0.396 | 0.465 |
| server.service.execute | 2.681 | 3.370 | 2.681 | 3.370 |
| server.service.handler | 0.381 | 0.486 | 0.381 | 0.486 |
| server.service.protobuf_decode | 0.389 | 0.529 | 0.389 | 0.529 |
| server.service.protobuf_encode | 0.429 | 0.492 | 0.429 | 0.492 |
| server.write.commands | 1.546 | 5.090 | 0.438 | 0.421 |
| server.write.consume | 1.444 | 2.391 | 0.403 | 0.343 |
| server.write.control_frames | 0.068 | 0.074 | 0.019 | 0.006 |
| server.write.data_frames | 0.891 | 0.840 | 0.891 | 0.840 |
| server.write.driver_wait | 164.782 | 73.039 | 6.140 | 2.833 |
| server.write.flush | 12.179 | 27.568 | 3.390 | 2.310 |
| server.write.frame_encode | 0.580 | 0.521 | 1.739 | 1.562 |
| server.write.grpc_response | 8.350 | 3.413 | 8.350 | 3.413 |
| server.write.header_frames | 0.597 | 0.566 | 1.193 | 1.133 |
| server.write.hpack | 0.600 | 0.642 | 1.200 | 1.285 |
| server.write.iov_build | 0.374 | 0.444 | 0.108 | 0.064 |
| server.write.open_streams | 0.070 | 0.074 | 0.039 | 0.013 |
| server.write.owner_acquire | 0.080 | 0.081 | 0.084 | 0.121 |
| server.write.owner_turn | 28.040 | 76.917 | 7.805 | 6.377 |
| server.write.ready_streams | 12.747 | 41.504 | 3.548 | 3.430 |
| server.write.reap_streams | 0.727 | 2.254 | 0.202 | 0.186 |
| server.write.syscall | 10.140 | 12.730 | 2.813 | 1.852 |

## 原始轮次

| 轮次 | QPS | runner Avg | runner P99 | client CPU 核 | server CPU 核 |
| --- | ---: | --- | --- | ---: | ---: |
| r1-w2-s0 | 91,864.43 | 1.39ms | 2.43ms | 1.8698 | 1.7943 |
| r1-w2-s97 | 89,515.35 | 1.43ms | 2.39ms | 1.8758 | 1.7969 |
| r1-w8-s0 | 117,404.25 | 1.09ms | 1.96ms | 2.8972 | 2.7887 |
| r1-w8-s97 | 114,237.83 | 1.12ms | 2.02ms | 2.9143 | 2.8001 |
| r2-w8-s97 | 111,902.37 | 1.14ms | 2.17ms | 2.8930 | 2.7921 |
| r2-w8-s0 | 118,473.82 | 1.08ms | 1.98ms | 2.9079 | 2.8369 |
| r2-w2-s97 | 89,952.62 | 1.42ms | 2.24ms | 1.8647 | 1.8005 |
| r2-w2-s0 | 94,136.74 | 1.36ms | 2.11ms | 1.8656 | 1.8004 |
| r3-w2-s0 | 79,012.63 | 1.62ms | 2.74ms | 1.8565 | 1.7890 |
| r3-w2-s97 | 76,563.47 | 1.67ms | 2.81ms | 1.8738 | 1.7793 |
| r3-w8-s0 | 116,696.65 | 1.10ms | 2.02ms | 2.8999 | 2.8302 |
| r3-w8-s97 | 116,671.98 | 1.10ms | 1.95ms | 2.9398 | 2.8277 |

## 复现与验证

```bash
cargo build --release -p vaelo-perf --offline
target/release/vaelo-perf --protocol grpc --scenario ping-pong --connections single \
  --client-workers 2 --server-workers 2 --concurrency 128 \
  --payload-size 16 --response-size 16 --iters 1000000 --warmup 10000 --profile-sample 97
# 8/8：将两个 workers 参数都改为 8；关闭采样：--profile-sample 0
python3 target/verification/grpc-timing-20261215/measure.py
python3 target/verification/grpc-timing-20261215/report.py
```

release 构建、cargo fmt --all --check、git diff --check 通过；164 个现有库测试通过，没有新增 UT。
12 次正式运行共 12,000,000 个请求，错误和预热错误均为 0。
结果、命令、CPU 与宿主 load：results.json；二进制校验值和基线：environment.json；
原始逐请求时间线保留在 r*-s97.log；所有步骤和间隔也导出为 steps.csv、timeline.csv。
本轮是诊断埋点，没有修改 reader/writer 的协议算法、批次参数或调度策略。
