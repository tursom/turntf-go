package turntf

import (
	"time"

	pb "github.com/tursom/turntf-go/internal/proto"
)

// WS 和 UDS 共用同一套登录凭据生命周期；缓存只属于该 Client，
// 不进入 LoginInfo、HTTP header 或 HTTP 登录请求。
func (c *Client) applyReconnectToken(login *pb.LoginRequest) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.reconnectToken == "" || c.reconnectTokenExpiresAt <= time.Now().Unix() {
		c.reconnectToken, c.reconnectTokenExpiresAt = "", 0
		return // 保留配置中的密码，过期凭据不发到服务端。
	}
	login.ReconnectToken = c.reconnectToken
	login.Password = ""
}

func (c *Client) saveReconnectToken(login *pb.LoginResponse) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	// 旧服务端不返回 token 时也覆盖缓存，避免重复使用上一次凭据。
	c.reconnectToken, c.reconnectTokenExpiresAt = login.ReconnectToken, login.ReconnectTokenExpiresAtUnix
}
