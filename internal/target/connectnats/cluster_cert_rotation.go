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
	"bufio"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"

	"github.com/chenjpu/chaoslab/internal/model"
)

func (r *Runner) executeClusterCertRotation(ctx context.Context) error {
	return r.executeFlowScenario(ctx, "cluster-cert-rotation", []string{
		"baseline-gateway-calls",
		"rotate-leaf-certs-sighup",
		"post-rotation-gateway-calls",
		"rotate-ca-and-leaf-certs-sighup",
		"post-ca-rotation-gateway-calls",
	}, r.runClusterCertRotationLoad)
}

func (r *Runner) runClusterCertRotationLoad(ctx context.Context) error {
	urls := r.cfg.ClusterURLs
	if len(urls) < 4 || len(r.topo.Replica) == 0 || len(r.cfg.ClusterContainers) < 4 {
		return fmt.Errorf("cluster-cert-rotation needs four URLs, four containers, and a replicated topology")
	}
	certDir := filepath.Dir(r.cfg.ClusterCA)
	caKeyPath := filepath.Join(certDir, "ca.key")
	serverCertPath := filepath.Join(certDir, "server.crt")
	serverKeyPath := filepath.Join(certDir, "server.key")
	clientCertPath := filepath.Join(certDir, "client.crt")
	clientKeyPath := filepath.Join(certDir, "client.key")
	for _, path := range []string{r.cfg.ClusterCA, caKeyPath, serverCertPath, serverKeyPath, r.cfg.ClusterCert, r.cfg.ClusterKey} {
		if _, err := os.Stat(path); err != nil {
			return fmt.Errorf("cluster-cert-rotation requires certificate file %s: %w", path, err)
		}
	}
	backup := make(map[string][]byte)
	for _, path := range []string{r.cfg.ClusterCA, caKeyPath, serverCertPath, serverKeyPath, clientCertPath, clientKeyPath} {
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		backup[path] = data
	}
	originalSerial, _ := tlsPeerSerial(urls[0], r.cfg.ClusterCA)
	rotated := false
	defer func() {
		if !rotated {
			return
		}
		for path, data := range backup {
			_ = os.WriteFile(path, data, 0o644)
		}
		for _, container := range r.cfg.ClusterContainers[:4] {
			_ = r.dockerContainerSignal(container, "HUP")
		}
		if originalSerial != "" {
			_, _ = waitPeerSerials(urls, r.cfg.ClusterCA, originalSerial, 5*time.Second)
		}
	}()

	b1URL := urls[2]
	b1Conn, err := r.connectNatsURLs("chaos-cert-rotation-mount-b1", []string{b1URL})
	if err != nil {
		return fmt.Errorf("connect B1 mount: %w", err)
	}
	defer b1Conn.Close()
	gwSide := "server:gateway#g1"
	gwMethod := &MethodDef{
		Name: "GwEcho", Shape: model.ShapeUnary, Behavior: model.BehaviorNormal,
		Spec: connect.Spec{Procedure: "/gw/GwEcho", StreamType: connect.StreamTypeUnary},
	}
	server := connect.NewServer()
	server.Register(connect.Method{Spec: gwMethod.Spec, Handler: r.observeHandler(handlerFor(*gwMethod))})
	gwService, err := connectnats.Mount(b1Conn, server,
		connectnats.WithMetrics(r.metrics.MetricsForSide(gwSide)),
		connectnats.WithMaxConcurrentCalls(maxMountedCalls),
	)
	if err != nil {
		return fmt.Errorf("mount B1 service: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = gwService.Shutdown(shutdownCtx)
		cancel()
	}()

	callGateway := func(prefix, url string, n int) (bool, int64, string) {
		conn, connErr := r.connectNatsURLs("chaos-cert-rotation-"+prefix, []string{url})
		if connErr != nil {
			return false, 0, connErr.Error()
		}
		defer conn.Close()
		metrics, tracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:cert-rotation-" + prefix))
		transport, transportErr := connectnats.NewTransport(conn, connectnats.WithMetrics(metrics))
		if transportErr != nil {
			return false, 0, transportErr.Error()
		}
		client := connect.NewClient(transport)
		before := r.replicaMetricEnded(gwSide, "/gw/GwEcho")
		ok := true
		detail := ""
		for i := 0; i < n; i++ {
			plan := r.directPlan("load", fmt.Sprintf("cert-rotation-%s-%02d", prefix, i), 0, 0, 32, 1, 0)
			plan.MethodOverride = gwMethod
			plan.ServiceOverride = "gw"
			plan.ClientOverride = client
			rec := r.executeCall(plan)
			if rec.Outcome != model.OutcomeOK {
				ok = false
				detail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
				break
			}
		}
		delta := r.replicaMetricEnded(gwSide, "/gw/GwEcho") - before
		_ = transport.Close()
		deadline := time.Now().Add(2 * time.Second)
		for tracker.Live() != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		return ok, delta, detail
	}

	baselineOK, baselineDelta, baselineDetail := callGateway("baseline", urls[0], 4)
	r.clusterCheck(0, "gw", "baseline-gateway-calls",
		"mTLS client reaches the gateway-mounted service before certificate rotation",
		baselineOK && baselineDelta == 4,
		fmt.Sprintf("gw_delta=%d %s", baselineDelta, baselineDetail))

	caCert, caKey, err := loadDevCA(r.cfg.ClusterCA, caKeyPath)
	if err != nil {
		return err
	}
	serverCert, serverKey, serverSerial, err := issueDevLeafCert(caCert, caKey, "nats",
		[]string{"localhost", "nats-1", "nats-2", "nats-3", "leaf", "a1", "a2", "b1", "b2"},
		[]net.IP{net.ParseIP("127.0.0.1")}, false)
	if err != nil {
		return err
	}
	clientCert, clientKey, _, err := issueDevLeafCert(caCert, caKey, "chaoslab-client", nil, nil, true)
	if err != nil {
		return err
	}
	if err := os.WriteFile(serverCertPath, serverCert, 0o644); err != nil {
		return fmt.Errorf("write server cert: %w", err)
	}
	if err := os.WriteFile(serverKeyPath, serverKey, 0o644); err != nil {
		return fmt.Errorf("write server key: %w", err)
	}
	if err := os.WriteFile(clientCertPath, clientCert, 0o644); err != nil {
		return fmt.Errorf("write client cert: %w", err)
	}
	if err := os.WriteFile(clientKeyPath, clientKey, 0o644); err != nil {
		return fmt.Errorf("write client key: %w", err)
	}
	rotated = true
	for _, container := range r.cfg.ClusterContainers[:4] {
		if err := r.dockerContainerSignal(container, "HUP"); err != nil {
			return fmt.Errorf("reload %s after cert rotation: %w", container, err)
		}
	}

	reloaded := false
	reloadDetail := ""
	reloadDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(reloadDeadline) {
		serialA1, errA1 := tlsPeerSerial(urls[0], r.cfg.ClusterCA)
		serialB1, errB1 := tlsPeerSerial(urls[2], r.cfg.ClusterCA)
		reloadDetail = fmt.Sprintf("a1=%s(%v) b1=%s(%v) want=%s", serialA1, errA1, serialB1, errB1, serverSerial)
		if errA1 == nil && errB1 == nil && serialA1 == serverSerial && serialB1 == serverSerial {
			reloaded = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	r.clusterCheck(0, "mtls", "rotated-server-cert-active",
		"A1 and B1 present the rotated server certificate after SIGHUP",
		reloaded, reloadDetail)

	postOK, postDelta, postDetail := callGateway("rotated", urls[0], 4)
	r.clusterCheck(1, "gw", "post-rotation-gateway-calls",
		"new client certificate reaches the gateway-mounted service after rotation",
		postOK && postDelta == 4,
		fmt.Sprintf("gw_delta=%d %s", postDelta, postDetail))

	bPinnedConn, err := r.connectNatsURLs("chaos-cert-rotation-pinned-b1", []string{b1URL})
	if err != nil {
		return fmt.Errorf("connect B1 client after rotation: %w", err)
	}
	defer bPinnedConn.Close()
	bMetrics, bTracker := connectnats.NewStreamTracker(r.metrics.MetricsForSide("client:cert-rotation-b"))
	bTransport, err := connectnats.NewTransport(bPinnedConn, connectnats.WithMetrics(bMetrics))
	if err != nil {
		return err
	}
	bClient := connect.NewClient(bTransport)
	primary := r.currentMount(mountPrimary)
	if primary == nil {
		return fmt.Errorf("primary mount is not running")
	}
	proc := r.topo.Services[0].Methods[0].Spec.Procedure
	beforePrimary := r.replicaMetricEnded(primary.side, proc)
	reverseOK := true
	reverseDetail := ""
	for i := 0; i < 4; i++ {
		plan := r.directPlan("load", fmt.Sprintf("cert-rotation-b-to-a-%02d", i), 0, 0, 32, 1, 0)
		plan.ClientOverride = bClient
		rec := r.executeCall(plan)
		if rec.Outcome != model.OutcomeOK {
			reverseOK = false
			reverseDetail = fmt.Sprintf("call=%s code=%s error=%s", rec.ID, rec.ErrorCode, rec.ErrorMessage)
			break
		}
	}
	primaryDelta := r.replicaMetricEnded(primary.side, proc) - beforePrimary
	_ = bTransport.Close()
	deadlineB := time.Now().Add(2 * time.Second)
	for bTracker.Live() != 0 && time.Now().Before(deadlineB) {
		time.Sleep(time.Millisecond)
	}
	r.clusterCheck(2, "svc01", "post-rotation-reverse-calls",
		"new client on B reaches cluster A services after leaf certificate rotation",
		reverseOK && primaryDelta == 4,
		fmt.Sprintf("primary_delta=%d %s", primaryDelta, reverseDetail))

	expectations := r.microExpectations()
	ping, pingErr := r.replicaMicroPing(expectations[0].name)
	r.clusterCheck(2, "svc01", "post-rotation-micro-discovery",
		"micro discovery remains reachable after leaf certificate rotation",
		pingErr == nil && ping.ID != "", fmt.Sprintf("id=%s err=%v", ping.ID, pingErr))

	// Rotate the root CA as well: write a brand new CA plus server/client
	// certificates signed by it, reload all nodes, and verify both sides.
	newCACertPEM, newCAKeyPEM, newCACert, newCAKey, err := issueDevCA("chaoslab-ca-rotated")
	if err != nil {
		return err
	}
	caServerCert, caServerKey, caServerSerial, err := issueDevLeafCert(newCACert, newCAKey, "nats",
		[]string{"localhost", "nats-1", "nats-2", "nats-3", "leaf", "a1", "a2", "b1", "b2"},
		[]net.IP{net.ParseIP("127.0.0.1")}, false)
	if err != nil {
		return err
	}
	caClientCert, caClientKey, _, err := issueDevLeafCert(newCACert, newCAKey, "chaoslab-client", nil, nil, true)
	if err != nil {
		return err
	}
	for path, data := range map[string][]byte{
		r.cfg.ClusterCA: newCACertPEM,
		caKeyPath:       newCAKeyPEM,
		serverCertPath:  caServerCert,
		serverKeyPath:   caServerKey,
		clientCertPath:  caClientCert,
		clientKeyPath:   caClientKey,
	} {
		if err := os.WriteFile(path, data, 0o644); err != nil {
			return fmt.Errorf("write rotated CA file %s: %w", path, err)
		}
	}
	for _, container := range r.cfg.ClusterContainers[:4] {
		if err := r.dockerContainerSignal(container, "HUP"); err != nil {
			return fmt.Errorf("reload %s after CA rotation: %w", container, err)
		}
	}
	caReloaded, caReloadDetail := waitPeerSerials(urls, r.cfg.ClusterCA, caServerSerial, 5*time.Second)
	r.clusterCheck(0, "mtls", "ca-rotated-server-cert-active",
		"A1 and B1 present a server certificate signed by the new CA after SIGHUP",
		caReloaded, caReloadDetail)

	oldDir, err := os.MkdirTemp("", "chaoslab-old-ca-*")
	if err != nil {
		return fmt.Errorf("create old CA temp dir: %w", err)
	}
	defer os.RemoveAll(oldDir)
	oldCAPath := filepath.Join(oldDir, "ca.crt")
	oldClientCertPath := filepath.Join(oldDir, "client.crt")
	oldClientKeyPath := filepath.Join(oldDir, "client.key")
	_ = os.WriteFile(oldCAPath, backup[r.cfg.ClusterCA], 0o644)
	_ = os.WriteFile(oldClientCertPath, backup[clientCertPath], 0o644)
	_ = os.WriteFile(oldClientKeyPath, backup[clientKeyPath], 0o644)
	oldConn, oldErr := nats.Connect(urls[0],
		nats.RootCAs(oldCAPath),
		nats.ClientCert(oldClientCertPath, oldClientKeyPath),
		nats.Timeout(2*time.Second),
		nats.NoReconnect(),
	)
	if oldErr == nil {
		oldConn.Close()
	}
	r.clusterCheck(0, "mtls", "old-ca-rejected",
		"a client using the previous CA and client certificate fails after CA rotation",
		oldErr != nil, fmt.Sprintf("rejected=%t", oldErr != nil))

	caPostOK, caPostDelta, caPostDetail := callGateway("ca-rotated", urls[0], 4)
	r.clusterCheck(1, "gw", "post-ca-rotation-gateway-calls",
		"client with new CA reaches the gateway-mounted service after CA rotation",
		caPostOK && caPostDelta == 4,
		fmt.Sprintf("gw_delta=%d %s", caPostDelta, caPostDetail))

	newMonitor, err := r.connectNatsURLs("chaos-ca-rotation-monitor", urls)
	if err != nil {
		return fmt.Errorf("connect monitor with new CA: %w", err)
	}
	defer newMonitor.Close()
	pingSubject := "$SRV.PING." + expectations[0].name
	pingCtx, pingCancel := context.WithTimeout(context.Background(), 2*time.Second)
	pingMsg, pingErr := newMonitor.RequestWithContext(pingCtx, pingSubject, nil)
	pingCancel()
	caPingOK := pingErr == nil
	if caPingOK {
		var newPing struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(pingMsg.Data, &newPing); err != nil || newPing.ID == "" {
			caPingOK = false
		}
	}
	r.clusterCheck(2, "svc01", "post-ca-rotation-micro-discovery",
		"micro discovery answers on a connection verified by the new CA",
		caPingOK, fmt.Sprintf("err=%v", pingErr))
	return nil
}

func issueDevCA(commonName string) (certPEM, keyPEM []byte, cert *x509.Certificate, key *rsa.PrivateKey, err error) {
	key, err = rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("generate CA key: %w", err)
	}
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("generate CA serial: %w", err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("create CA certificate: %w", err)
	}
	cert, err = x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("parse generated CA certificate: %w", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	return certPEM, keyPEM, cert, key, nil
}

func waitPeerSerials(urls []string, caPath, want string, timeout time.Duration) (bool, string) {
	deadline := time.Now().Add(timeout)
	detail := ""
	for time.Now().Before(deadline) {
		serialA1, errA1 := tlsPeerSerial(urls[0], caPath)
		serialB1, errB1 := tlsPeerSerial(urls[2], caPath)
		detail = fmt.Sprintf("a1=%s(%v) b1=%s(%v) want=%s", serialA1, errA1, serialB1, errB1, want)
		if errA1 == nil && errB1 == nil && serialA1 == want && serialB1 == want {
			return true, detail
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false, detail
}

func loadDevCA(certPath, keyPath string) (*x509.Certificate, *rsa.PrivateKey, error) {
	certData, err := os.ReadFile(certPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read CA cert: %w", err)
	}
	block, _ := pem.Decode(certData)
	if block == nil {
		return nil, nil, fmt.Errorf("decode CA cert PEM from %s", certPath)
	}
	caCert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("parse CA cert: %w", err)
	}
	keyData, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read CA key: %w", err)
	}
	keyBlock, _ := pem.Decode(keyData)
	if keyBlock == nil {
		return nil, nil, fmt.Errorf("decode CA key PEM from %s", keyPath)
	}
	var caKey *rsa.PrivateKey
	switch keyBlock.Type {
	case "RSA PRIVATE KEY":
		caKey, err = x509.ParsePKCS1PrivateKey(keyBlock.Bytes)
	case "PRIVATE KEY":
		var parsed any
		parsed, err = x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
		if err == nil {
			var ok bool
			caKey, ok = parsed.(*rsa.PrivateKey)
			if !ok {
				err = fmt.Errorf("CA key is %T, want RSA", parsed)
			}
		}
	default:
		err = fmt.Errorf("unsupported CA key PEM type %q", keyBlock.Type)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("parse CA key: %w", err)
	}
	return caCert, caKey, nil
}

func issueDevLeafCert(
	caCert *x509.Certificate,
	caKey *rsa.PrivateKey,
	commonName string,
	dnsNames []string,
	ips []net.IP,
	client bool,
) (certPEM, keyPEM []byte, serial string, err error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, nil, "", fmt.Errorf("generate leaf key: %w", err)
	}
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	serialInt, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, nil, "", fmt.Errorf("generate serial: %w", err)
	}
	now := time.Now()
	notAfter := now.Add(24 * time.Hour)
	if caCert.NotAfter.Before(notAfter) {
		notAfter = caCert.NotAfter
	}
	usage := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	if client {
		usage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	template := &x509.Certificate{
		SerialNumber:          serialInt,
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           usage,
		BasicConstraintsValid: true,
		DNSNames:              dnsNames,
		IPAddresses:           ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
	if err != nil {
		return nil, nil, "", fmt.Errorf("sign leaf cert: %w", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	return certPEM, keyPEM, serialInt.String(), nil
}

func tlsPeerSerial(rawURL, caPath string) (string, error) {
	addr := strings.TrimPrefix(rawURL, "tls://")
	addr = strings.TrimPrefix(addr, "nats://")
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return "", err
	}
	caData, err := os.ReadFile(caPath)
	if err != nil {
		return "", err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caData) {
		return "", fmt.Errorf("no certificates in %s", caPath)
	}
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	raw, err := dialer.Dial("tcp", addr)
	if err != nil {
		return "", err
	}
	defer raw.Close()
	_ = raw.SetDeadline(time.Now().Add(3 * time.Second))
	// NATS announces itself with a plaintext INFO line before the TLS upgrade
	// on tls:// listeners.
	reader := bufio.NewReader(raw)
	info, err := reader.ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("read NATS INFO: %w", err)
	}
	if !strings.HasPrefix(info, "INFO ") {
		return "", fmt.Errorf("unexpected NATS greeting %q", strings.TrimSpace(info))
	}
	conn := tls.Client(raw, &tls.Config{
		RootCAs:    pool,
		ServerName: host,
		MinVersion: tls.VersionTLS12,
	})
	if err := conn.Handshake(); err != nil {
		return "", err
	}
	certs := conn.ConnectionState().PeerCertificates
	if len(certs) == 0 {
		return "", fmt.Errorf("TLS peer presented no certificate")
	}
	return certs[0].SerialNumber.String(), nil
}
