# Go SDK 功能清单

本清单以本轮服务端 `proto/client.proto`、`docs/client-websocket.md` 和 `docs/point-to-point-stream.md` 及实际实现为依据。模块本地协议与服务端一致，仅保留 Go SDK 自己的 `go_package`。协议版本为 `client-v1alpha5`，不允许与旧 wire epoch 混用。

## 传输与认证

| 能力 | Go SDK 状态与边界 |
| --- | --- |
| WebSocket | 支持 `/ws/client` 与 `/ws/realtime`，首帧 Protobuf 登录；升级请求不携带业务鉴权 token |
| 原生 Unix socket | 支持普通 mode 1 和 realtime mode 2；保留长度前缀、帧预算、并发写、取消与关闭语义；失败只重试 UDS |
| HTTP JSON | 独立 `HTTPClient`；每次调用显式传入 HTTP Bearer token；没有 HTTP-over-UDS |
| 登录选择器 | `(NodeID, UserID)` 与 `LoginName` 二选一；密码通过 `PasswordInput` 处理 |
| 重连凭据 | WS/UDS 共用缓存逻辑；每次成功登录刷新生成字段 `ReconnectToken` 与到期时间；有效 token 替代密码，过期或缺失则用配置密码 |
| 鉴权拒绝 | 登录 `unauthorized` 清空缓存，终止当前 Client 的自动重连并通过 `OnError` 报告；调用方显式新建 Client 进行密码登录。协议版本错误也停止重连 |
| 凭据隔离 | 重连 token 仅在 Client 内存保存，不进入 `LoginInfo`、HTTP Bearer、HTTP 登录正文或 URL |
| ZeroMQ | 当前 Go SDK 没有该传输适配器；不能因服务端有入口而视为 SDK 已支持 |

`RealtimeStream` 的受限连接只支持瞬时发送、专用 StreamFrame、在线态/会话查询、Ping 和 Ack；普通连接设置 `TransientOnly` 仍保留完整 RPC，只关闭持久化补发和推送。

## 公共客户端 RPC 覆盖

下表覆盖当前 `ClientEnvelope` 的全部 24 个分支。订阅与黑名单复用附件 RPC；没有独立的旧订阅/黑名单 wire 消息。

| 协议请求 | Go 公共入口 | HTTPClient 对应能力 |
| --- | --- | --- |
| `login` | `Connect` 自动处理 | 四个 `Login*` 密码登录方法，签发独立 HTTP token |
| `send_message` | `SendMessage` / `SendPacket` / `SendPacketToSession` | `PostMessage` / `PostMessageWithOptions` / `PostPacket` / `PostPacketWithOptions` |
| `ack_message` | 推送持久化成功后自动 Ack | 不参与长连接 Ack |
| `ping` | `Ping` 与自动 Ping | 无长连接 Ping |
| `create_user` | `CreateUser` / `CreateChannel` | 同名方法 |
| `get_user` | `GetUser` | 同名方法 |
| `update_user` | `UpdateUser` | 同名方法 |
| `delete_user` | `DeleteUser` | 同名方法 |
| `list_users` | `ListUsers` / `WSListUsers` | `ListUsers` |
| `list_messages` | `ListMessages` / `WSListMessages` | `ListMessages`，另支持 HTTP peer 过滤 |
| `upsert_user_attachment` | `UpsertAttachment` / `CreateSubscription` / `SubscribeChannel` / `BlockUser` | `UpsertAttachment` / `CreateSubscription` / `BlockUser` |
| `delete_user_attachment` | `DeleteAttachment` / `UnsubscribeChannel` / `UnblockUser` | `DeleteAttachment` / `UnblockUser` |
| `list_user_attachments` | `ListAttachments` / `ListSubscriptions` / `ListBlockedUsers` | `ListAttachments` / `ListBlockedUsers` |
| `get_user_metadata` | `GetUserMetadata` / `WSGetUserMetadata` | `GetUserMetadata` |
| `upsert_user_metadata` | `UpsertUserMetadata` / `WSUpsertUserMetadata` | `UpsertUserMetadata` |
| `delete_user_metadata` | `DeleteUserMetadata` / `WSDeleteUserMetadata` | `DeleteUserMetadata` |
| `scan_user_metadata` | `ScanUserMetadata` / `WSScanUserMetadata` | `ScanUserMetadata` |
| `list_events` | `ListEvents` | 同名方法 |
| `operations_status` | `OperationsStatus`，含消息及事件日志修剪状态 | 同名方法 |
| `metrics` | `Metrics` | 同名方法 |
| `list_cluster_nodes` | `ListClusterNodes` | 同名方法 |
| `list_node_logged_in_users` | `ListNodeLoggedInUsers` | 同名方法 |
| `resolve_user_sessions` | `ResolveUserSessions` | 尚无对应 helper |
| `stream_frame` | `SendStreamFrame` / `SendStreamFrameTracked` | 无对应 helper |

元数据长连接接口传输原始 `Value` 字节，HTTP 另支持 `TypedValue`。HTTP 发送入口当前没有 `target_session` 参数；新带选项方法遇到非空 `TargetSession` 会明确报错，使用长连接方法完成会话定向。管理员轨迹查询 `/ops/traces/{trace_id}`、集群探测等运维扩展路由尚无专用 HTTP helper，可使用返回的 TraceID 接入管理平台。

## 发送追踪与兼容性

`SendMessageInput` 和 `SendPacketInput` 都提供 `TraceRequested`，默认 `false`。成功响应的 `trace_id` 分别保存在 `Message.TraceID` 与 `RelayAccepted.TraceID`；`SendMessage`、`SendPacket` 和原简单发送方法的返回签名不变。TraceID 是本次受理结果，不是送达确认，历史和推送不保证携带。轨迹默认保留 10 分钟，只在显式诊断时采集，不包含正文。

HTTP 使用 `PostMessageWithOptions(ctx, token, SendMessageInput{...})` 和 `PostPacketWithOptions(ctx, token, SendPacketInput{...})` 选择追踪并获取结果；旧 `PostMessage` / `PostPacket` 保持原签名和默认行为，旧 PostPacket 继续允许成功响应无正文。`SendMessageInput.SyncMode` 同时适用于长连接和 HTTP：空值、`MessageSyncModeForceSync` 或 `MessageSyncModeNoSync`；只有 Pebble 执行额外同步策略。

## 当前用户选择器与游标

`UserRef{}` 在 `GetUser`、消息列表、四种元数据方法中表示当前登录用户。附件列表允许省略 owner，类型限空值、订阅或黑名单；附件写入/删除只对订阅和黑名单允许省略 owner。频道管理/写入、修改/删除用户、发送目标与解析会话仍须显式有效地址。半空或负数地址不会退回当前用户。HTTP 使用 `/nodes/0/users/0/...` 表示相同的当前用户语义。

消息去重的完整 key 是 `(recipient.node_id, recipient.user_id, node_id, seq)`；普通用户、频道、广播的相同生产节点/序号必须分开保存。`Message.Cursor()`、生成字段转换、ACK 和重连 `seen_messages` 都保留 recipient。旧数据省略 recipient 时服务端只按当前登录用户收件箱解释，不代表任意收件人。

`MemoryCursorStore` 用完整 `MessageCursor` 作 key。`SaveMessage` 不会提前加入已提交游标集合；`SaveCursor` 幂等加入游标并在占位记录中保留 recipient。消息正文保存与读取时复制，避免调用方修改存储内容。存储只在内存，重启会丢失；生产环境由调用方实现持久化 `CursorStore`，遵守 `SaveMessage -> SaveCursor -> AckMessage -> OnMessage`。

## Go 模块已有扩展

| 扩展 | 已有能力与边界 |
| --- | --- |
| 专用 StreamFrame | 独立请求/推送/结果，不经过 `SendMessage` 或 `TransientAccepted`。保留 Open/OpenAck/Data/Ack/Resume/Close、epoch、offset、窗口与旧 epoch 丢弃语义 |
| tracked stream send | 返回 request ID 后异步经 `StreamSendHandler` 报告结果；有 pending 上限，断线/关闭失败清理。成功写入与服务端路由结果分开，路由成功也不代表对端消费 |
| StreamMux / StreamConn | 按认证远端 peer 分配 mux，提供字节流读写、背压和恢复；多 peer 不可混用同一个 mux |
| Relay | Go 已有可靠等级、窗口/重传、顺序控制、Flush 和有界分发；是 SDK 在瞬时包上的封装 |
| 独立 `p2p/` 实验模块 | ICE controlled + QUIC server，可选 STUN、证书固定、TLS 1.3、DATAGRAM。需要应用通过认证信道交换信令并约束对端；不自动成为 Client 传输，不自动走 mesh，也不是服务端 datagram 公共 API。独立 go.mod，测试需 `GOWORK=off` |

未实现的 datagram 设计不计入服务端或本 SDK 公共 RPC。平台依赖方面，UDS 需要支持 AF_UNIX 的系统；本轮在 Linux 验证，未声称完成 Windows/macOS 验证。P2P 实验能力不要求移植到其他语言。

## 验证范围

根模块运行 `go test ./... -count=1` 与 `go test -race ./... -count=1`；独立 P2P 模块在其目录用 `GOWORK=off` 执行相同测试。新增回归使用真实本地 WS/AF_UNIX socket，覆盖 token 轮换/缺失/过期/拒绝、HTTP 凭据隔离、追踪默认与显式发送、recipient 游标恢复、当前用户空选择器及非法地址边界。既有 StreamFrame/tracked、Relay 测试继续纳入全量验证；这些测试不替代父会话的真服务互通和跨 SDK 矩阵。
