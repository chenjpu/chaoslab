# Changelog

本项目的显著变更记录在此文件中。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [Unreleased]

## [0.1.0] - 2026-12-31

> **0.1.0（首个公开版本，2026-12-31）**：chaoslab 是 `connectnats-go` 的确定性混沌与验证工具集，不修改被测库线协议 v1、Go API 签名与选项默认值。

### 新增

- **确定性负载与本地故障注入**：smoke/light/heavy/soak 负载，13 类本地故障（proxy delay/bandwidth/cut/flap、NATS kill/stop、max-payload、service shutdown、client cancel/restart/shutdown），帧级注入与定向场景 opening-cancel、late-frame、credit-stall、slow-consumer、restart-opening、cancel-loss、callback-panic、protocol-adversarial、resource-limits、replica-failover、reconnect-patterns、burst、compound-faults。
- **双 oracle 与证据产物**：strict/lenient 双判定、known-boundary 归类（连接丢失残留、握手/响应帧丢失、client-stream 尾部丢失等）、调用账本、metrics、micro PING/INFO/STATS 对账、goroutine/fd/heap 资源快照、确定性 seed 与 `chaos recheck` 离线重评；`--stream-ledger` 有界内存账本与 `cancel-checks.json` 持久化。
- **Docker 集群与安全场景**：本地 3 节点 compose 集群与 cluster-smoke、cluster-faults、cluster-network-faults、cluster-reload、cluster-auth、cluster-tls-leaf、cluster-gateway、cluster-tls-gateway、cluster-cert-rotation、cluster-gateway-faults、cluster-link-faults、cluster-leaf-faults；包含 route 端口选择性过滤与叶证书/CA 根轮换。
- **NATS 版本与资源矩阵**：最近 N-2 支持矩阵 `2.12.15 / 2.14.11 / 2.15.4`（NATS 跳号跳过 2.13，无发布版本），`headers`/`max_payload` 探针与 `cluster-reload` 跨版本验证；严格资源、进程级 fd 耗尽、6MB OOM kill/恢复、0.01 CPU burner、0.001 CPU 硬配额与 CFS 调度饥饿实验。
- **WAN/网络仿真**：WSL2 netns+veth+tc netem WAN 仿真（三节点 + 客户端，约 40ms RTT，cluster-smoke 72 calls）与 route 端口过滤实验。
- **回归与发现**：9 条 finding（7 条 bug 与 2 条 hardening 均已修复）及指向 `connectnats-go` 的最小复现；`repro/clientstreamtail` 确定性边界回归；`docs/decisions.md` ADR-CL-001～066 与 `docs/verification.md` 完整验证矩阵/未验证边界。
- **实跑证据**：30m/2h/4h 流式 soak（4h 4.65M calls，in-run heap 峰值 11.51MB 常数级），各场景 seed/race/负向边界结果见 `docs/verification.md`。

### 兼容性与边界

- 需要 Go 1.27+（Windows 使用当前 Go 1.28rc1，WSL 使用 Go 1.27.3）；`go.mod` 以 `replace` 指向同级 `../connectnats-go`，首次使用请按 README 同时检出两个仓库。验证基准为 `connectnats-go` `8135894`（v1.1.1 代码）与 `nats-server` v2.15.4。
- `artifacts/`、`bin/` 与 `deploy/docker/certs/` 不随仓库发布；证据产物在本地生成。
- 已知未验证边界：物理跨机 WAN、4h 以上 soak、低于 0.001 CPU 的硬配额/宿主机内核实时调度、Windows SIGTERM/SIGINT 子进程投递。
