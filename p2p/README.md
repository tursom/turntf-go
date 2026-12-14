# turntf-go/p2p

可选独立模块 `github.com/tursom/turntf-go/p2p`。Go 是 ICE controlled 和 QUIC 服务端；发起方负责 ICE controlling 和 QUIC 客户端。QUIC 直接复用 Pion ICE 选定的路径，不再绑定 UDP 端口。

## 接入

通过已认证、保密且防篡改的通道交换 JSON 字节。`sender` 必须是通道认证的真实身份（包括必要的租户、节点等信息）。**先与独立配置的白名单精确比对，不能从 JSON 取身份，也不能用收到的 sender 填白名单。** `Accept` 在解析前执行此检查。调用方负责防重放和限流，不要记录完整信令。

```go
cfg := p2p.Config{AllowedSender: trustedPeerID, STUN: stunURL}
conn, err := cfg.Accept(ctx, sender, offer, func(ctx context.Context, answer []byte) error {
    return sendToPeer(ctx, sender, answer)
})
if err != nil { return err }
defer conn.Close()
data, err := conn.ReceiveDatagram(ctx)
if err != nil { return err }
return conn.SendDatagram(data)
```

- 回调应遵守 `ctx`，发送后立即返回。建连总超时 `HandshakeTimeout` 默认 15 秒；成功后建连上下文不再控制连接。`Close` 可重复调用，对端断开也会自动回收。
- `STUN` 留空仅收集 IPv4/IPv6 host；可选 `stun:host:port` 收集 srflx。禁用 mDNS、TURN。默认禁用回环，仅本机测试开启 `AllowLoopback`。
- 每条信令最多 16 KiB。`type` 为 `turntf_p2p_offer` 或 `turntf_p2p_answer`，`version` 为 `1`，`id` 为发起方随机生成的 32 位小写十六进制串，answer 原样返回。另含 `ufrag`、`pwd`、`candidates`（1..32 条无 `candidate:` 前缀的 ICE marshal 字符串）及 `cert`（标准带填充 Base64 的单张 DER）。只接受 UDP component 1 的 host/srflx，目标必须是数字单播 IP，排除未指定、组播、链路本地地址。srflx 的 `raddr` 可为隐私占位符，不用作连接目标。
- 双方每次使用新的 P-256 自签叶子证书，按对端信令固定 DER。客户端须出示 offer 中的证书，并验证服务端 DNS SAN `turntf-p2p.invalid`。TLS 1.3，ALPN `turntf-p2p/1`，禁用 0-RTT 和 PMTUD，初始 MTU 1200，空闲 5 秒、保活 1 秒。业务仅用不可靠 DATAGRAM，每包 1..1100 字节，收发越界返回 `ErrDatagramSize`。

## 测试与互操作

在本目录运行，不修改上层 `go.work`：

```sh
GOWORK=off go test -race ./...
GOWORK=off go run ./cmd/interop
```

`interop` 仅供可信本机父进程通过私有管道调用，默认允许回环，可设 `TURNTF_P2P_STUN=stun:host:port`。stdin 写一行 offer，stdout 仅输出一行 answer，诊断走 stderr。随后通过 QUIC 原样回显二进制数据报，收到恰好为 ASCII `done` 的包不回显并正常退出。握手后最多等待 20 秒，进程总上限 45 秒，超时或错误非零退出。
