package turntf

import (
	"context"

	"github.com/coder/websocket"
)

// clientTransport 只抽象完整 Protobuf 消息的读写和关闭。沿用 websocket 的
// 方法签名使其直接满足接口，保留原有关闭码和写取消语义，无需额外适配层。
// 实现必须使用可比较的指针，以便 Client 隔离重连前后的连接代次。
type clientTransport interface {
	Read(context.Context) (websocket.MessageType, []byte, error)
	Write(context.Context, websocket.MessageType, []byte) error
	Close(websocket.StatusCode, string) error
	CloseNow() error
}
