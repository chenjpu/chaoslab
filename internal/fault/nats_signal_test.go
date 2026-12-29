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
	"net"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"
)

func TestNatsProcessSignalsGracefulExit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not support delivering SIGTERM/SIGINT to a child process")
	}
	bin, err := NatsServerBinary()
	if err != nil {
		t.Skipf("nats-server binary unavailable: %v", err)
	}
	for _, tc := range []struct {
		name string
		sig  os.Signal
	}{
		{name: "SIGTERM", sig: syscall.SIGTERM},
		{name: "SIGINT", sig: os.Interrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc, err := StartNats(bin, "127.0.0.1", 0, filepath.Join(t.TempDir(), "nats.log"))
			if err != nil {
				t.Fatalf("StartNats: %v", err)
			}
			addr := proc.Addr()
			if err := proc.Signal(tc.sig); err != nil {
				_ = proc.Kill()
				t.Fatalf("Signal(%s): %v", tc.name, err)
			}
			if err := proc.Wait(5 * time.Second); err != nil {
				_ = proc.Kill()
				t.Fatalf("process did not exit after %s: %v", tc.name, err)
			}
			if proc.Running() {
				t.Fatalf("process still marked running after %s", tc.name)
			}
			if conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond); err == nil {
				_ = conn.Close()
				t.Fatalf("port %s still accepts connections after %s", addr, tc.name)
			}
			if err := proc.Signal(tc.sig); err == nil {
				t.Fatalf("Signal on exited process succeeded")
			}
		})
	}
}
