# 原生 Unix socket 接入

`Client` 支持与服务端 `services.unix` 入口直接建立 `AF_UNIX / SOCK_STREAM` 连接。设置 `Config.UnixSocketPath` 非空后选择 UDS；留空保持原有 WebSocket 行为。连接使用 `net.Dialer.DialContext(ctx, "unix", path)`，路径不存在、权限不足或服务重启均按原有退避策略重试同一路径。

## 配置与模式

```go
client, err := turntf.NewClient(turntf.Config{
	BaseURL: "http://192.168.1.10:8080",
	UnixSocketPath: "/run/turntf/client.sock",
	UnixMaxFrameBytes: 0, // 默认 1 MiB
	RealtimeStream: false,
	Credentials: turntf.Credentials{
		LoginName: "alice.login",
		Password: turntf.MustPlainPassword("alice-password"),
	},
	CursorStore: turntf.NewMemoryCursorStore(),
	PingInterval: 30 * time.Second,
	RequestTimeout: 10 * time.Second,
})
if err != nil {
	return err
}
defer client.Close()
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if err := client.Connect(ctx); err != nil {
	return err
}
// 连接成功后取消首次连接的 ctx 不会关闭会话，后续操作使用各自的 ctx。
return client.Ping(context.Background())
```

以上片段需要 `context`、`time` 和 `turntf "github.com/tursom/turntf-go"` 导入。

| 字段 | 语义 |
|---|---|
| `BaseURL` | 沿用必填契约；UDS 下仅用于 `HTTP()` 和显式 `Login*()` 等 HTTP helper，`Connect` 不使用它登录 |
| `UnixSocketPath` | 非空即启用 UDS，相对路径以客户端工作目录为准；失败不会切回 WS |
| `UnixMaxFrameBytes` | 0 使用 1048576，非零允许 1..8388608；未启用 UDS 时不校验此字段 |
| `RealtimeStream=false` | 握手 mode 1，与 `/ws/client` 相同的普通会话能力 |
| `RealtimeStream=true` | 握手 mode 2，与 `/ws/realtime` 相同；仅实时能力，不补发历史，服务端拒绝持久化和管理类 RPC |
| `TransientOnly` | 原样传入登录；服务端 mode 2 自身强制 realtime，不依赖该字段 |

帧限制包括整个序列化 Protobuf envelope，不仅是业务 payload。发送和接收均受客户端限制，同时受服务端配置限制；两端不会协商上限，应配置兼容预算。

## 握手、帧与取消

连接后写入 8 字节握手：`TNTF`、version `1`、mode `1` 或 `2`、两个零字节 flags。服务端没有单独的握手响应，下一帧直接是原有 `LoginRequest`，之后读取 `LoginResponse`。传输 version 和 `client-v1alpha5` 是独立的版本字段。

每帧为 4 字节大端无符号 payload 长度，加原始 Protobuf envelope。长度必须在 `1..UnixMaxFrameBytes` 内；零长度、超限或截断都会关闭连接，不尝试重新同步字节流。长度验证后才分配 payload；同一个 `bufio.Reader` 跨登录和后续推送复用，支持拆包与连续多帧。

并发写按完整帧串行提交，通过 `net.Buffers` 分别写长度头和只读 payload，不拼接复制或修改业务字节。写期限取调用方 ctx、`RequestTimeout` 和 10 秒的最早值。UDS 写入取消、超时或写失败会终止该连接，以免后续帧接在半帧之后；上层可观察断线，pending RPC 和 tracked StreamFrame 会失败，由调用方决定是否重发。WS 继续采用既有的共享写入取消策略。

每次读帧前设置最长 45 秒的期限，调用方更早的 deadline 优先；取消和 `Close` 直接关闭 socket，中断阻塞读写。保留默认 30 秒应用层 Ping，可避免空闲会话超时。首次 `Connect(ctx)` 等待期间取消或到期会关闭整个 UDS 客户端；需要重新连接时新建 `Client`。连接成功后的 ctx 仅用于首次连接等待，持续会话由 `Close` 管理。

## 登录、重连与推送

UDS 沿用账号选择器、密码哈希、协议版本检查、`session_ref`、请求 ID 和响应关联。`SaveMessage -> SaveCursor -> AckMessage -> OnMessage` 顺序不变；重连前重新读取 `LoadSeenMessages()`。`SendStreamFrame`、tracked stream send 和 `StreamHandler` 复用原有处理路径。

服务端返回有效短期 reconnect token 后，后续登录保留同一账号选择器，使用 token 并省略密码；每次成功登录刷新 token。token 已过期或服务端没有返回 token 时使用配置中的密码；服务端拒绝 token 返回 `unauthorized` 时清除缓存并停止自动重连，经 `OnError` 报告错误。需要调用方显式新建 Client 进行密码登录。token 仅存于该 Client 内存，不用作 HTTP Bearer token。

本地 proto/generated 已与服务端同步，直接使用 `LoginRequest.ReconnectToken`、`LoginResponse.ReconnectToken` 和 `ReconnectTokenExpiresAtUnix` 生成字段。WS 与 UDS 共用认证缓存和生命周期，不再读写私有 unknown fields。发送追踪、当前用户选择器、recipient 游标及专用 StreamFrame 同样复用公共路径，详见 [功能清单](features.md)。

`HTTPClient` 仍只通过 HTTP JSON 工作，不支持 HTTP-over-UDS。业务主动调用 `client.HTTP()` 或 `client.Login*()` 时仍访问 `BaseURL`，UDS 连接本身不会触发 HTTP 请求。

## 容器与部署

客户端和服务端需要同一宿主内核、支持 Unix socket 的操作系统和文件系统。共享 socket 所在目录，例如双方均挂载 `-v "$PWD/run/turntf:/run/turntf"`，并使用 `/run/turntf/client.sock`。挂载目录可让重启后的客户端发现新 socket inode；只挂载 socket 文件会保留旧 inode。按服务端 socket 权限配置共同 UID/GID 或用户组，并保证父目录可遍历。路径长度受操作系统 `sockaddr_un` 限制，建议使用短目录。

## 验证

```bash
go test ./... -count=1
go test -race ./... -count=1
```

`unix_test.go` 使用真实 Unix listener，验证两种 mode 的握手、登录、Ping/Pong、推送、StreamFrame、重连凭据和游标恢复、pending 失败、拆包/粘包、边界帧、并发写、取消与关闭。真服务互通由集成验证负责。
