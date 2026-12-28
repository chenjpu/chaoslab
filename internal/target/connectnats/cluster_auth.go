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

package connectnats

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"

	"github.com/chenjpu/chaoslab/internal/model"
)

func (r *Runner) executeClusterAuth(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-auth", []string{
		"limited-user-permissions",
		"reload-publish-permissions",
		"reload-password-rotation",
		"restore-original-auth",
	}, r.runClusterAuthLoad)
}

func connectClusterAuth(url, user, password string) (*nats.Conn, <-chan error, error) {
	errCh := make(chan error, 8)
	conn, err := nats.Connect(url,
		nats.UserInfo(user, password),
		nats.NoReconnect(),
		nats.Timeout(2*time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, asyncErr error) {
			select {
			case errCh <- asyncErr:
			default:
			}
		}),
	)
	if err != nil {
		return nil, errCh, err
	}
	return conn, errCh, nil
}

func authPublishAllowed(conn *nats.Conn, errCh <-chan error, subject string) (bool, string) {
	for {
		select {
		case <-errCh:
		default:
			goto drained
		}
	}
drained:
	if err := conn.Publish(subject, []byte("auth-probe")); err != nil {
		return false, err.Error()
	}
	if err := conn.Flush(); err != nil {
		return false, err.Error()
	}
	select {
	case err := <-errCh:
		return false, err.Error()
	case <-time.After(150 * time.Millisecond):
		return true, ""
	}
}

func (r *Runner) rewriteClusterConfig(path string, data []byte, container string) error {
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := r.dockerContainerSignal(container, "HUP"); err != nil {
		return err
	}
	time.Sleep(400 * time.Millisecond)
	return nil
}

func (r *Runner) runClusterAuthLoad(ctx context.Context) error {
	if len(r.cfg.ClusterConfigs) < 2 || len(r.cfg.ClusterContainers) < 2 {
		return fmt.Errorf("cluster-auth needs at least two configs and containers")
	}
	container := r.cfg.ClusterContainers[0]
	configPath := r.cfg.ClusterConfigs[0]
	url := r.cfg.ClusterURLs[0]
	original, err := os.ReadFile(configPath)
	if err != nil {
		return fmt.Errorf("read %s: %w", configPath, err)
	}
	modified := false
	defer func() {
		if !modified {
			return
		}
		_ = os.WriteFile(configPath, original, 0o644)
		_ = r.dockerContainerSignal(container, "HUP")
	}()

	// 1. Initial limited user: publish allowed on svc01, denied on svc02.
	conn, errCh, err := connectClusterAuth(url, "limited", "secret1")
	if err != nil {
		return fmt.Errorf("connect limited/secret1: %w", err)
	}
	allowed, allowedDetail := authPublishAllowed(conn, errCh, "connect.rpc.svc01.Ping")
	denied, deniedDetail := authPublishAllowed(conn, errCh, "connect.rpc.svc02.Ping")
	conn.Close()
	r.clusterCheck(0, "connectnats", "limited-user-permissions",
		"limited user can publish svc01 and is denied svc02",
		allowed && !denied && strings.Contains(strings.ToLower(deniedDetail), "permission"),
		fmt.Sprintf("allowed=%t(%s) denied=%t(%s)", allowed, allowedDetail, denied, deniedDetail))

	// 1b. Credential and permission failures: wrong password must be
	// rejected without echoing the password, and a user whose response-pool
	// subscription is denied must fail NewTransport with permission_denied.
	badConn, _, badErr := connectClusterAuth(url, "limited", "wrong-secret")
	if badErr == nil {
		badConn.Close()
	}
	errorText := ""
	if badErr != nil {
		errorText = badErr.Error()
	}
	badPasswordOK := badErr != nil &&
		!strings.Contains(errorText, "wrong-secret") &&
		!strings.Contains(errorText, "secret1") &&
		!strings.Contains(errorText, "secret2")
	r.clusterCheck(0, "connectnats", "wrong-password-sanitized",
		"wrong password is rejected with an error that does not echo credentials",
		badPasswordOK, fmt.Sprintf("rejected=%t", badErr != nil))

	nosubConn, _, nosubErr := connectClusterAuth(url, "nosub", "secret1")
	poolCode := ""
	if nosubErr != nil {
		poolCode = "connect:" + nosubErr.Error()
	} else {
		transport, transportErr := connectnats.NewTransport(nosubConn)
		if transportErr == nil {
			_ = transport.Close()
		} else {
			poolCode = connect.CodeOf(transportErr).String()
		}
		nosubConn.Close()
	}
	r.clusterCheck(0, "connectnats", "denied-response-pool-permission",
		"a user without response-pool subscribe permission fails NewTransport with permission_denied",
		nosubErr == nil && poolCode == connect.CodePermissionDenied.String(),
		"code="+poolCode)

	// 2. Reload publish permissions to svc02 only.
	updated := strings.Replace(string(original), `publish: "connect.rpc.svc01.>"`, `publish: "connect.rpc.svc02.>"`, 1)
	if updated == string(original) {
		return fmt.Errorf("nats-1.conf does not contain the expected limited publish rule")
	}
	modified = true
	if err := r.rewriteClusterConfig(configPath, []byte(updated), container); err != nil {
		return err
	}
	conn2, errCh2, err := connectClusterAuth(url, "limited", "secret1")
	if err != nil {
		return fmt.Errorf("connect limited/secret1 after permission reload: %w", err)
	}
	svc02Allowed, svc02Detail := authPublishAllowed(conn2, errCh2, "connect.rpc.svc02.Ping")
	svc01Denied, svc01Detail := authPublishAllowed(conn2, errCh2, "connect.rpc.svc01.Ping")
	conn2.Close()
	r.clusterCheck(1, "connectnats", "reload-publish-permissions",
		"SIGHUP reload swaps limited user publish permission to svc02",
		svc02Allowed && !svc01Denied,
		fmt.Sprintf("svc02_allowed=%t(%s) svc01_denied=%t(%s)", svc02Allowed, svc02Detail, svc01Denied, svc01Detail))

	// 3. Reload password secret1 -> secret2.
	rotated := strings.Replace(updated, `password: "secret1"`, `password: "secret2"`, 1)
	if rotated == updated {
		return fmt.Errorf("nats-1.conf does not contain the expected limited password")
	}
	if err := r.rewriteClusterConfig(configPath, []byte(rotated), container); err != nil {
		return err
	}
	oldConn, _, oldErr := connectClusterAuth(url, "limited", "secret1")
	if oldErr == nil {
		oldConn.Close()
	}
	newConn, newErrCh, newErr := connectClusterAuth(url, "limited", "secret2")
	passwordOK := oldErr != nil && newErr == nil
	detail := fmt.Sprintf("old_err=%v new_err=%v", oldErr, newErr)
	if newErr == nil {
		okNew, publishDetail := authPublishAllowed(newConn, newErrCh, "connect.rpc.svc02.Ping")
		passwordOK = passwordOK && okNew
		detail += " publish=" + publishDetail
		newConn.Close()
	}
	r.clusterCheck(2, "connectnats", "reload-password-rotation",
		"SIGHUP reload rejects the old password and accepts the rotated password",
		passwordOK, detail)

	// 4. Restore original auth config and verify original credentials work.
	if err := r.rewriteClusterConfig(configPath, original, container); err != nil {
		return err
	}
	modified = false
	restored, restoredErrCh, err := connectClusterAuth(url, "limited", "secret1")
	restoreOK := err == nil
	restoreDetail := fmt.Sprintf("connect_err=%v", err)
	if err == nil {
		okPublish, publishDetail := authPublishAllowed(restored, restoredErrCh, "connect.rpc.svc01.Ping")
		restoreOK = restoreOK && okPublish
		restoreDetail = fmt.Sprintf("svc01_allowed=%t(%s)", okPublish, publishDetail)
		restored.Close()
	}
	rec := r.executeCall(r.directPlan("load", "cluster-auth-data-plane", 0, 0, 32, 1, 0))
	r.clusterCheck(3, "connectnats", "restore-original-auth",
		"original auth config persists reload and unauthenticated harness data plane keeps working",
		restoreOK && rec.Outcome == model.OutcomeOK,
		fmt.Sprintf("%s data_outcome=%s data_code=%s", restoreDetail, rec.Outcome, rec.ErrorCode))
	return nil
}
