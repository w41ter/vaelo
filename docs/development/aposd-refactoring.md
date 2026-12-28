# APoSD 重构复核清单

本轮按设计决策计数，覆盖 110 项。每项标注文件和可搜索的符号。调用处同步迁移、格式调整、测试和上一轮的 gRPC 接收缓冲重构不计入。对外保留原有调用方式，内部让协议模块负责分帧、状态转换和错误映射。

| 范围 | 项数 |
| --- | ---: |
| 缓冲区与协议识别 | 6 |
| HTTP 消息体与调用 | 6 |
| HTTP/1 头部与解码 | 15 |
| HTTP/1 编码与发送 | 22 |
| HTTP/2 消息与连接 | 11 |
| bRPC 帧和元数据 | 10 |
| RPC 客户端与 gRPC | 22 |
| 服务注册与响应 | 8 |
| 运行时指标 | 10 |

## 验证范围

- `cargo test --workspace --no-fail-fast` 覆盖各协议、服务注册、运行时和代码生成。
- `cargo test -p vaelo --all-features --lib` 额外覆盖开启性能分析后的构建。
- `cargo run --offline -p grpc-interop` 检查与 tonic 的双向互通、流控、元数据、取消和连接复用。
- `cargo xtask perf run --suite quick --offline` 检查小消息延迟、吞吐和 64 KiB 负载。此套件不提供重构前后的性能对照。
- `cargo fmt --all --check` 和 `git diff --check` 检查格式及空白字符。

## 缓冲区与协议识别

[`buffer/iobuf.rs`](../../crates/vaelo/src/buffer/iobuf.rs)

1. `cursor` 通过只读游标跨块读取，不必拼接整个前缀。
2. `peek` 固定长度读取用数组表达所需长度和不足时的返回值。
3. `copy_prefix_into` 允许调用方提供栈上暂存区，封装跨块拷贝。

[`protocol/mod.rs`](../../crates/vaelo/src/protocol/mod.rs)

4. `probe_signature` 统一 bRPC 与 HTTP/2 的增量签名匹配，按块比较。

[`protocol/http1/mod.rs`](../../crates/vaelo/src/protocol/http1/mod.rs)

5. `probe` 用栈上缓冲区替代探测时的临时 Vec。
6. `CLIENT_PREFACE` 直接引用 HTTP/2 定义的连接前言，消除两套字节常量。

## HTTP 消息体与调用

[`http.rs`](../../crates/vaelo/src/http.rs)

7. `BoxBody` 收拢请求和响应携带的固定地址动态消息体类型。
8. `MapBodyError` 采用标准 Body 关联错误类型，删除两套内部擦除接口。
9. `poll_frame` 用 pin_project_lite 替换两处不安全的固定地址投影。
10. `exact_length` 在一个位置判断长度上下界是否一致。
11. `frame` 隐藏生产者轮询，统一异步取帧入口。
12. `HttpCallHandle` 将成功和失败的终态转换合并，等待时保留调用。

## HTTP/1 头部与解码

[`protocol/http1/mod.rs`](../../crates/vaelo/src/protocol/http1/mod.rs)
13. `parse_head` 统一头部读取上限、截断和结束标记检查。
14. `http_version` 统一 httparse 到 HTTP 版本的转换。
15. `ParsedFields` 将字段表、分帧方式和连接关闭决策作为解析结果返回。
16. `parse_fields` 集中请求与响应的非法字段错误码选择。
17. `parse_fields` 只在一处解析和比较重复 Content-Length。
18. `parse_fields` 对 Transfer-Encoding 和长度同时出现的情况统一拒绝。
19. `is_chunked_only` 用单值比较验证仅支持 chunked 的约束。
20. `decoder` 将无长度请求和无长度响应的不同默认行为纳入解码器选择。
21. `decoder` 在生成定长解码器前统一检查大小上限并保留无正文状态码规则。
22. `parse_chunk_size` 分离扩展截断、文本转换和十六进制校验。
23. `take_data` 在取走数据时同步累计正文长度。
24. `check_capacity` 用剩余额度统一检查分块和读至关闭两种消息体。
25. `BodyState` 合并定长与分块数据的切片逻辑，保留各自的下一状态。
26. `ChunkDataCrlf` 用定长前缀检查 CRLF，避免为两个字节分配向量。
27. `parse_trailers` 采用标准字节切片去空白操作，删除自维护实现。

## HTTP/1 编码与发送

[`protocol/http1/mod.rs`](../../crates/vaelo/src/protocol/http1/mod.rs)
28. `write_fields` 统一请求、响应及尾字段的行编码。
29. `set_framing` 合并流式和缓冲消息的长度及分块字段生成。
30. `encode_request_head` 将已验证的请求头编码改成无失败返回值。
31. `response_head` 合并缓冲和流式响应的状态行及关闭标志编码。

[`protocol/http1/outbound.rs`](../../crates/vaelo/src/protocol/http1/outbound.rs)

32. `BodyEncoder` 将 HTTP/1 消息体分帧从两个会话中独立出来。
33. `Fixed` 通过剩余字节的检查减法识别正文超长。
34. `delayed` 由编码器持有定长请求最后一帧，响应仍可立即发送。
35. `Chunked` 将尾字段限制在分块编码状态内。
36. `encode` 在分帧前忽略空 DATA，防止误发结束块。
37. `finish` 集中校验定长正文是否提前结束。
38. `encode_last_chunk` 将尾字段和结束块生成留在编码器内。

[`protocol/http1/client.rs`](../../crates/vaelo/src/protocol/http1/client.rs)

39. `RequestBody` 将请求形式与完成通知分离。
40. `Http1PendingCall` 将上下文和响应完成器作为整体在提交和等待队列间传递。
41. `issue` 统一两种请求的资源申请、令牌和等待句柄创建。
42. `try_acquire_owner` 收拢写入所有权的原子操作与内存序。
43. `can_submit` 统一已完成及过期请求的提交前检查。
44. `encode_failed` 同步处理编码错误的 HTTP 结果和调用上下文。
45. `emit_streaming` 将等待队列登记和失败回滚与数据写入分开。
46. `write_body` 对空正文和非空正文共用绑定调用上下文的最终写入。
47. `write_partial` 统一中间帧写入及传输错误转换。
48. `next_frame` 仅在等待生产者时处理截止时间，保留原有调度范围。
49. `WriteFailure` 用错误类型表达连接清理策略，消除多个调用处的布尔参数。

## HTTP/2 消息与连接

[`protocol/http2/message.rs`](../../crates/vaelo/src/protocol/http2/message.rs)

50. `decode_fields` 共用普通字段和尾字段的校验及重复值追加，限制初始容量以避免为重复值预留独立键。
51. `decode` 从请求和响应的 Content-Length 统一推导长度提示。
52. `fields` 集中逐跳字段过滤并保留仅请求忽略 Host 的规则。
53. `HeaderIndexing` 集中请求凭据和响应 Cookie 的 HPACK 索引策略。
54. `stream` 统一流式请求和响应的消息体发送循环。
55. `send_headers` 由轮询闭包持有待发头部，编译时区分初始头与尾字段。
56. `send_data` 由轮询闭包保留背压期间的 DATA，编译时区分最终空帧。

[`protocol/http2/client.rs`](../../crates/vaelo/src/protocol/http2/client.rs)

57. `opened` 在同一次加锁中取得请求和目标地址，缩短临界区。
58. `encode_request_headers` 移除不会失败的字段转换结果及其闭包嵌套。

[`protocol/http2/connection.rs`](../../crates/vaelo/src/protocol/http2/connection.rs)

59. `control_value` 为 RST_STREAM 和 WINDOW_UPDATE 统一四字节长度校验和网络序读取。
60. `check_retired_stream` 根据发起方与已打开的最大编号统一判断迟到控制帧。

## bRPC 帧和元数据

[`protocol/brpc/mod.rs`](../../crates/vaelo/src/protocol/brpc/mod.rs)

61. `BrpcProtocolConfig` 静态协议实例和默认配置复用一组限制。
62. `DecodedFrame` 把已解码元数据、关联编号、载荷和附件命名为独立字段。
63. `BrpcCompression` 在帧解码边界统一校验压缩方式。
64. `attachment_size` 合并附件长度校验及载荷拆分逻辑。
65. `encode_frame` 统一请求与响应的元数据限制和帧总长计算。
66. `write_meta` 由帧编码器负责固定头和拼接，具体消息只提供元数据写入。
67. `nested_len` 复用请求嵌套元数据长度，避免再次遍历可选字段。
68. `encode_key` 用 prost 的 WireType 及字段键工具替代手工位运算。
69. `encoded_len_varint` 使用 prost 的变长整数长度计算和写入，删除本地循环。
70. `put_integer` 封装整数标签及数值写入顺序。

## RPC 客户端与 gRPC

[`client/call.rs`](../../crates/vaelo/src/client/call.rs)

71. `CallDeadline` 用互斥类型表示相对超时和绝对截止时间。

[`client/grpc.rs`](../../crates/vaelo/src/client/grpc.rs)

72. `prepare` 统一端点选择和采样时机。
73. `into_wire_parts` 在同一入口拒绝不兼容的 bRPC 专属选项。
74. `allocate_context` 共享调用上下文分配和资源耗尽映射。

[`client/streaming.rs`](../../crates/vaelo/src/client/streaming.rs)

75. `from_raw` 删除只转发参数的流构造层。
76. `transpose` 用标准转换表达消息、错误和流结束。
77. `open_request_stream` 共用客户端流与双向流的提交和发送端就绪等待。
78. `StreamingCallHandle` 用可取出的 Result 表示打开结果和已消费状态。
79. `take_trailers` 将已结束流的尾字段移交给接收方，避免克隆。

[`protocol/grpc/client.rs`](../../crates/vaelo/src/protocol/grpc/client.rs)

80. `GrpcTarget` 将连接键、生命周期策略、gRPC 和 HTTP/2 配置组合传入。
81. `acquire` 获取连接时同时登记活跃调用，避免两条路径分别管理。
82. `allocate` 统一池化交换对象的初始化并延迟构造具体状态。
83. `InitialRequest` 在一个锁内移交初始头和可选首条消息。
84. `request_streaming` 从首条消息推导是否返回发送端，删除长期保存的冗余标志。
85. `OpeningHalf` 绑定每个方向的打开结果与等待者，统一轮询和注册。
86. `take_wakers` 集中取走等待者，保持锁外唤醒。
87. `cancel_transport` 统一取走取消句柄并在释放互斥锁后取消。
88. `stream_canceled` 统一取消回调及主动取消的缺省状态。
89. `ensure_writable` 让批量入队与异步发送共用半关闭检查。
90. `poll_data` 统一普通发送和半关闭的 DATA 提交并保留完成后再标记的顺序。
91. `validate_response_headers` 统一一元和流式响应的 HTTP 状态及内容类型校验。
92. `grpc_timeout_value` 使用整数向上取整表达超时单位换算。

## 服务注册与响应

[`server/service/mod.rs`](../../crates/vaelo/src/server/service/mod.rs)

93. `ServiceRegistryInner` 共享空注册表与原始处理器注册表的缺省状态。
94. `unknown_method` 合并路由未找到与索引无效时的错误响应。
95. `dispatch` 三种服务入口共用控制器创建和调用统计生命周期。

[`server/service/methods.rs`](../../crates/vaelo/src/server/service/methods.rs)

96. `decode_request` 统一单条 protobuf 请求解码及错误转换。
97. `streaming_reply` 共用服务端流和双向流的异步结果转换。
98. `decode_json_request` 连续载荷直接借用字节，跨块载荷通过游标解码。

[`server/response.rs`](../../crates/vaelo/src/server/response.rs)

99. `with_metadata` 统一 HTTP、RPC 和增量响应的附件及两类元数据移交。
100. `failed` 从空响应构造错误响应，避免重复维护缺省字段。

## 运行时指标

[`runtime/variables/internal.rs`](../../crates/vaelo/src/runtime/variables/internal.rs)

101. `report` 集中内部指标注册失败的日志策略。
102. `DEFAULT_WINDOW` 将内部速率和窗口指标的默认时长从调用方移入注册层。
103. `push_sanitized` 让性能分析与 RPC 指标使用同一名称规范化实现。

[`runtime/rpc_variables.rs`](../../crates/vaelo/src/runtime/rpc_variables.rs)

104. `variable_name` 依据名称片段长度预留字符串空间。
105. `expose` 使用静态名称注册传输计数器的每秒速率及窗口指标。

[`runtime/variables/registry.rs`](../../crates/vaelo/src/runtime/variables/registry.rs)

106. `VariablesState` 用一次哈希查找完成注册，重名时直接交还传入的名称。
107. `expose` 仅在名称可用时才执行变量构造，防止重复注册增加采样引用。
108. `expose_sampled` 将采样注册和解锁后启动后台线程的顺序集中管理。
109. `sampler` 延迟构造采样状态，命中已有采样器时不再创建临时样本环。
110. `set_max_window` 新建状态在放入槽位前设置窗口，省去插入后再次查找。
