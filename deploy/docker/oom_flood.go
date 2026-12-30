//go:build ignore

// Helper for the strict-resource OOM matrix: connect a raw NATS subscriber
// that stops reading, then publish 64KiB messages until the 6MB-limited
// nats-1 container is OOM-killed by the cgroup.
//
// Usage:
//
//	docker compose -f deploy/docker/docker-compose.yml \
//	  -f deploy/docker/docker-compose.strict.yml up -d
//	go run deploy/docker/oom_flood.go
//	docker inspect chaoslab-nats-1 --format '{{.State.OOMKilled}} {{.State.ExitCode}}'
package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"time"
)

func dial() net.Conn {
	c, err := net.DialTimeout("tcp", "127.0.0.1:14222", 2*time.Second)
	if err != nil {
		panic(err)
	}
	r := bufio.NewReader(c)
	line, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "INFO ") {
		panic(fmt.Sprintf("INFO: %q %v", line, err))
	}
	_, _ = c.Write([]byte("CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"no_responders\":true}\r\n"))
	return c
}

func main() {
	sub := dial()
	defer sub.Close()
	_, _ = sub.Write([]byte("SUB foo 1\r\n"))
	pub := dial()
	defer pub.Close()
	payload := make([]byte, 64*1024)
	for i := range payload {
		payload[i] = 'x'
	}
	head := []byte(fmt.Sprintf("PUB foo %d\r\n", len(payload)))
	msg := append(append(head, payload...), '\r', '\n')
	for i := 0; i < 2000; i++ {
		_ = pub.SetWriteDeadline(time.Now().Add(time.Second))
		if _, err := pub.Write(msg); err != nil {
			fmt.Printf("publish stopped at %d: %v\n", i, err)
			return
		}
	}
	fmt.Println("published 2000 x 64KiB")
}
