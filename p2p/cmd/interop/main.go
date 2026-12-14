// Command interop 仅供本机互操作测试：父进程通过私有管道提供可信信令。
package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"time"

	"github.com/tursom/turntf-go/p2p"
)

func main() {
	// 硬上限也覆盖父进程未写换行、阻塞 stdout、对端只发 keepalive 等情况。
	watchdog := time.AfterFunc(45*time.Second, func() {
		fmt.Fprintln(os.Stderr, "interop: timeout")
		os.Exit(1)
	})
	defer watchdog.Stop()
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "interop:", err)
		os.Exit(1)
	}
}

func run() error {
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(nil, p2p.MaxSignalSize+2) // 可含 CRLF
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return err
		}
		return fmt.Errorf("missing offer")
	}
	const parent = "local-test-parent"
	cfg := p2p.Config{AllowedSender: parent, AllowLoopback: true, STUN: os.Getenv("TURNTF_P2P_STUN")}
	conn, err := cfg.Accept(context.Background(), parent, scanner.Bytes(), func(_ context.Context, answer []byte) error {
		_, err := os.Stdout.Write(append(answer, '\n'))
		return err
	})
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		data, err := conn.ReceiveDatagram(ctx)
		if err != nil {
			return err
		}
		if string(data) == "done" {
			return nil
		}
		if err := conn.SendDatagram(data); err != nil {
			return err
		}
	}
}
