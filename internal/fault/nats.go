// Copyright 2026 chenjpu
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fault

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"time"
)

// NatsServerBinary locates nats-server. CHAOS_NATS_SERVER wins, then the
// repository-local bin directory, then PATH.
func NatsServerBinary() (string, error) {
	exe := "nats-server"
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	if env := os.Getenv("CHAOS_NATS_SERVER"); env != "" {
		if _, err := os.Stat(env); err != nil {
			return "", fmt.Errorf("CHAOS_NATS_SERVER=%q: %w", env, err)
		}
		return env, nil
	}
	candidates := []string{
		filepath.Join("bin", exe),
		filepath.Join("..", "bin", exe),
		filepath.Join("..", "..", "bin", exe),
	}
	for _, candidate := range candidates {
		if st, err := os.Stat(candidate); err == nil && !st.IsDir() {
			abs, _ := filepath.Abs(candidate)
			return abs, nil
		}
	}
	if path, err := exec.LookPath(exe); err == nil {
		return path, nil
	}
	return "", errors.New("nats-server not found; build bin/nats-server or set CHAOS_NATS_SERVER")
}

// FreePort asks the OS for an unused loopback TCP port.
func FreePort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	addr, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		_ = listener.Close()
		return 0, fmt.Errorf("unexpected listener address %T", listener.Addr())
	}
	port := addr.Port
	_ = listener.Close()
	return port, nil
}

// NatsProcess manages one external nats-server process on a fixed port.
type NatsProcess struct {
	bin     string
	host    string
	port    int
	logPath string
	args    []string

	mu      sync.Mutex
	cmd     *exec.Cmd
	done    chan struct{}
	waitErr error
	pid     int
	starts  int
}

// StartNats starts nats-server on host:port and waits until it accepts TCP
// connections.
func StartNats(bin, host string, port int, logPath string, extraArgs ...string) (*NatsProcess, error) {
	if port <= 0 {
		free, err := FreePort()
		if err != nil {
			return nil, fmt.Errorf("nats: free port: %w", err)
		}
		port = free
	}
	p := &NatsProcess{
		bin:     bin,
		host:    host,
		port:    port,
		logPath: logPath,
		args:    append([]string{"-a", host, "-p", strconv.Itoa(port)}, extraArgs...),
	}
	if err := p.start(); err != nil {
		return nil, err
	}
	if err := p.WaitReady(10 * time.Second); err != nil {
		_ = p.Kill()
		return nil, err
	}
	return p, nil
}

// URL returns the direct nats:// URL of the server.
func (p *NatsProcess) URL() string {
	return fmt.Sprintf("nats://%s:%d", p.host, p.port)
}

// Addr returns host:port.
func (p *NatsProcess) Addr() string {
	return net.JoinHostPort(p.host, strconv.Itoa(p.port))
}

// Pid returns the current process id, or zero when stopped.
func (p *NatsProcess) Pid() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pid
}

// Starts returns how many times the process has been launched.
func (p *NatsProcess) Starts() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.starts
}

func (p *NatsProcess) start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.startLocked()
}

func (p *NatsProcess) startLocked() error {
	if p.cmd != nil {
		return errors.New("nats: process already running")
	}
	logFile, err := os.OpenFile(p.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("nats: open log: %w", err)
	}
	cmd := exec.Command(p.bin, p.args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return fmt.Errorf("nats: start %s %v: %w", p.bin, p.args, err)
	}
	_ = logFile.Close()
	done := make(chan struct{})
	p.cmd = cmd
	p.done = done
	p.pid = cmd.Process.Pid
	p.starts++
	go func(c *exec.Cmd, ch chan struct{}) {
		err := c.Wait()
		p.mu.Lock()
		if p.done == ch {
			p.waitErr = err
			p.cmd = nil
			p.pid = 0
		}
		p.mu.Unlock()
		close(ch)
	}(cmd, done)
	return nil
}

// WaitReady polls the client port until a TCP connection succeeds.
func (p *NatsProcess) WaitReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", p.Addr(), 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		time.Sleep(30 * time.Millisecond)
	}
	if p.Pid() == 0 {
		return fmt.Errorf("nats: process exited before becoming ready; see %s", p.logPath)
	}
	return fmt.Errorf("nats: %s did not accept connections within %v", p.Addr(), timeout)
}

// Kill sends an ungraceful kill and waits for the process to exit. It is
// idempotent when the process is already stopped.
func (p *NatsProcess) Kill() error {
	p.mu.Lock()
	cmd, done := p.cmd, p.done
	p.mu.Unlock()
	if cmd == nil {
		return nil
	}
	_ = cmd.Process.Kill()
	return waitDone(done, 5*time.Second, "kill")
}

// StopGraceful asks the local nats-server CLI to stop the process with its
// lame-duck/control path, falling back to Kill on timeout. A non-nil error
// reports that the fallback was used; the process is stopped either way.
func (p *NatsProcess) StopGraceful(timeout time.Duration) error {
	p.mu.Lock()
	pid, done := p.pid, p.done
	bin := p.bin
	p.mu.Unlock()
	if pid == 0 {
		return nil
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(stopCtx, bin, "-sl", "stop="+strconv.Itoa(pid))
	if out, err := cmd.CombinedOutput(); err != nil {
		killErr := p.Kill()
		return fmt.Errorf("nats: graceful stop pid %d failed (%v, output %q); kill fallback %v", pid, err, string(out), killErr)
	}
	if err := waitDone(done, timeout, "graceful stop"); err != nil {
		killErr := p.Kill()
		return fmt.Errorf("%w; kill fallback %v", err, killErr)
	}
	return nil
}

// RestartWithConfig starts nats-server again after it has been stopped using
// the given config file in place of the previous one. It fails if the old
// process is still running and leaves the new arguments in place for later
// Restart calls.
func (p *NatsProcess) RestartWithConfig(configPath string, timeout time.Duration) error {
	p.mu.Lock()
	if p.cmd != nil {
		p.mu.Unlock()
		return errors.New("nats: RestartWithConfig called while process is running")
	}
	p.args = []string{"-a", p.host, "-p", strconv.Itoa(p.port), "-c", configPath}
	p.mu.Unlock()
	return p.Restart(timeout)
}

// Restart starts nats-server again after it has been stopped. It fails if the
// old process is still running.
func (p *NatsProcess) Restart(timeout time.Duration) error {
	p.mu.Lock()
	running := p.cmd != nil
	p.mu.Unlock()
	if running {
		return errors.New("nats: Restart called while process is running")
	}
	if err := p.start(); err != nil {
		return err
	}
	return p.WaitReady(timeout)
}

// Running reports whether the process is currently started.
func (p *NatsProcess) Running() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cmd != nil
}

// Signal sends an OS signal to the running nats-server process. It is used by
// signal-handling tests on platforms that support process signals.
func (p *NatsProcess) Signal(sig os.Signal) error {
	p.mu.Lock()
	cmd := p.cmd
	p.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return errors.New("nats: process is not running")
	}
	return cmd.Process.Signal(sig)
}

// Wait waits for the current process to exit, up to timeout. It is idempotent
// when the process is already stopped.
func (p *NatsProcess) Wait(timeout time.Duration) error {
	p.mu.Lock()
	done := p.done
	p.mu.Unlock()
	if done == nil {
		return nil
	}
	return waitDone(done, timeout, "wait")
}

func waitDone(done <-chan struct{}, timeout time.Duration, what string) error {
	if done == nil {
		return nil
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-timer.C:
		return fmt.Errorf("nats: %s timed out after %v", what, timeout)
	}
}
