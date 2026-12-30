# chaoslab 验证矩阵与未验证边界

本页汇总 `chaoslab` 已实际运行的验证范围、复现入口与明确未验证边界。详细设计与决策见 [decisions.md](decisions.md)（ADR-CL-001～066），finding 见 [findings/README.md](findings/README.md)。所有证据产物在本地 `artifacts/`（不随仓库分发）。

## 1. 基础门禁

在 `chaoslab` 目录：

```sh
gofmt -l <changed files>        # 仓库在 Windows 检出为 CRLF，只要求改动的 Go 文件格式化
go vet ./...
go test ./... -count=1
go test -race ./... -count=1
```

- Windows 与 Linux/WSL（Go 1.27.3 linux/amd64）均执行过 `go vet`、`go test`、`go test -race`，通过（2026-12-28/29，main 7042785）。
- 端到端场景需要本地 `nats-server` 二进制（`CHAOS_NATS_SERVER` 或 `bin/nats-server`），不在 `go test ./...` 中自动运行。
- 复现 finding 用 `CHAOSLAB_REPRO=1 go test ./repro/<dir> -count=1`。

## 2. 本地进程 / 负载 / 长时验证

| 验证项 | 命令（省略 `--out` 时自动生成 artifacts 目录） | 实测结果（Linux/WSL，nats-server v2.15.4） |
| --- | --- | --- |
| 快速冒烟 | `go run ./cmd/chaos run --scenario smoke --seed 1` | 通过；`light`/`heavy` 默认故障场景通过（历史证据见 ADR 账本） |
| 默认 5m heavy seed1 | `go run ./cmd/chaos run --scenario heavy --seed 1` | 242229 calls（194615 ok + 47614 error），13 故障窗口，handlers 212702/212702，strict/lenient PASS，known-boundaries=1（`connection-loss-handshake-frame`），heap 2,165,152 vs baseline 713,800，goroutines 3→3，fds 12→12，wall 306.8s（ADR-CL-047） |
| 默认 5m heavy seed2 | `go run ./cmd/chaos run --scenario heavy --seed 2` | 258408 calls（214204 ok + 44204 error），13 故障窗口，handlers 234167/234167，strict/lenient PASS，known-boundaries=0，heap 2,265,776 vs baseline 708,192，goroutines 3→3，fds 12→12，wall 305.5s（ADR-CL-047） |
| 30m soak（内存账本） | `go run ./cmd/chaos run --scenario soak --seed 1 --duration 30m` | 583264 calls（574887 ok + 8377 error），180 个故障窗口（4 类各 45），handlers 574963/574963，strict/lenient PASS，known-boundaries=0；182 个采样点；NATS 连接 4、订阅 19 稳定，live max 8，handlers active max 3；周期 heap 峰值 2.09GB 为 harness 账本成本，释放后 final heap 1,852,784 vs baseline 709,448（+1.14MB），goroutines 3→3，fds 12→12；`soak-recovery`/`soak-resource-drift` 通过（ADR-CL-048） |
| 流式账本 soak 30s | `go run ./cmd/chaos run --scenario soak --seed 1 --duration 30s`（soak 默认 `stream_ledger=true`） | 9603 calls PASS；`soak-samples.json` in-run heap 峰值 2.26MB、final 样本 1.83MB（同规模内存账本版本约 23.8MB；仅流式账本未关按流表时 12.96MB），goroutines 52→44、fds 26→26、NATS 连接 4/订阅 19 不变；oracle 与内存路径等价（ADR-CL-053/055） |
| 2h 流式账本 soak | `go run ./cmd/chaos run --scenario soak --seed 1 --duration 2h`（Linux/WSL，main d592330） | 2,329,504 calls（2,294,997 ok + 34,507 error），720 故障窗口（4 类各 180），handlers 2,295,277/2,295,277，wall 7246.1s；722 采样点，in-run heap 峰值 **7.18MB**、final 样本 4.48MB（首跑未关按流表时 2.94GB），goroutines 42..78、fds 14..34、NATS 连接/订阅始终 4/19，live max 9，handlers active max 4；`soak-recovery`/`soak-resource-drift` 通过；oracle 重评 strict/lenient PASS、known-boundaries=1（`connection-loss-client-stream-tail`，`/svc01/Collect` 在 proxy-flap 下尾部请求帧丢失，响应仅前缀）；teardown heap 增长 2.03MB、goroutines 3→3、fds 12→12（ADR-CL-056） |
| 4h 流式账本 soak | `go run ./cmd/chaos run --scenario soak --seed 1 --duration 4h`（Linux/WSL，main 3e7283b） | 4,654,374 calls（4,585,972 ok + 68,402 error），1440 故障窗口（4 类各 360），handlers 4,586,473/4,586,473，wall 14526.0s，strict/lenient PASS、known-boundaries=0；1442 采样点，in-run heap 1.43MB..11.51MB、final 6.91MB，goroutines 41..76（final 44）、fds 14..31（final 26）、NATS 连接/订阅始终 4/19，live max 9、handlers active max 4；`soak-recovery`/`soak-resource-drift` 通过；teardown heap 增长 3.33MB、goroutines 3→3、fds 12→12（ADR-CL-059） |
| 定向场景 | `opening-cancel`、`late-frame`、`credit-stall`、`slow-consumer`、`restart-opening`、`cancel-loss`、`callback-panic`、`protocol-adversarial`、`resource-limits`、`replica-failover`、`reconnect-patterns`、`burst`、`compound-faults` | 各场景 seed1/seed2 与 `-race` 通过，预期错误码/资源归零/micro 对账断言见对应 ADR-CL-006～043、045 |
| 离线重评 `recheck` | `go run ./cmd/chaos recheck --artifacts artifacts/<dir> [--out <dir>]` | 流式重读 `calls.jsonl` 并用当前 oracle 重算 summary/report（默认写 `<dir>/recheck`，不改原产物）；2h soak artifacts 2,329,504 calls 重评 strict/lenient PASS、known-boundaries=1（`connection-loss-client-stream-tail` `/svc01/Collect`），耗时 59.3s；30s soak 9,521 calls PASS；旧版无 `cancel-checks.json` 的 `check13-opening-cancel` 仅跳过 50 个 expect_cancel 校验并告警；新场景运行写入 `cancel-checks.json`（opening-cancel 8s 80 条，recheck 无告警 PASS）（ADR-CL-062） |
| client-stream 尾部丢失回归 | `CHAOSLAB_REPRO=1 go test ./repro/clientstreamtail -v -count=1` | 确定性 drop 3 个 client→server `msg` 帧（保留 open 内嵌首消息与 close-send）：control 响应 `abcd`/服务端 4 条；故障下响应仅前缀 `a`/服务端 1 条，proxy 观察到 open 与 close-send，客户端仍为成功响应（ADR-CL-062） |

30m soak 中 in-run heap 样本包含内存账本（58 万条调用），不是被测库泄漏；最终资源判定在 `releaseRunState` 释放账本与 proxy milestone 后进行。

## 3. Docker 集群 / 网络 / 安全验证

所有 compose 位于 `deploy/docker/`，默认 `nats:2.15.4`；使用本地一次性容器后执行 `docker compose ... down -v`。证书由 `deploy/docker/gen-certs.ps1` 生成到被 gitignore 的 `deploy/docker/certs/`。

| 场景 | 拓扑与关键参数 | 实测结果 |
| --- | --- | --- |
| `cluster-smoke` | `docker-compose.yml`，`--cluster-urls nats://127.0.0.1:14222,14223,14224` | 72 calls PASS；跨节点四形状、queue-group 分布、micro PING/INFO/STATS 与 metrics 对账（ADR-CL-030） |
| `cluster-faults` | 同上 + `--cluster-containers chaoslab-nats-1,2,3` | 122 calls PASS；replica kill/graceful stop/lame-duck、primary graceful stop 接管与恢复（ADR-CL-031/033/035） |
| `cluster-network-faults` | 同上 + `--cluster-net-containers chaoslab-net-1,2,3` | 40 calls PASS；node-2 网络断开/恢复、`tc netem delay 80ms 10ms loss 2%`（ADR-CL-032） |
| `cluster-link-faults` | 同上 + sidecars | 31 calls PASS（seed1/seed2/`go run -race`）；node-2 定向 `netem delay 60ms 10ms loss 2% reorder 10%`（seed1 平均 104.9ms）、`tbf 128kbit`（1227.6ms）；仅 TCP 6222 route-port 过滤期间跨节点调用 4 个干净失败（均 `deadline_exceeded`），node-2 本机 4222 直连 4/4 成功（`direct_delta=4`，平均 0.7ms），移除过滤后恢复（attempts=2，平均 111.3ms），`route-port-only-isolation` 与 `route-port-only-recovery` 均通过（ADR-CL-041/063） |
| `cluster-reload` | 同上 + `--cluster-configs deploy/docker/nats-{1,2,3}.conf` | 4 calls PASS；SIGHUP 降 `max_payload` 拒绝 96KiB，恢复后成功（ADR-CL-034） |
| `cluster-auth` | 同上 + `--cluster-configs` | 6 项 cluster-check 全通过（seed1/seed2）；limited publish 权限、SIGHUP 重载、密码轮换、错误密码脱敏、`nosub` response-pool 拒绝映射 `permission_denied`、恢复数据面（ADR-CL-035/049） |
| `cluster-tls-leaf` | `docker-compose.tls-leaf.yml`，4 个 `tls://` URL + `--cluster-ca` | 16 calls PASS；TLS hub+leaf 双向路由、TLS monitor、`$SRV.PING`（ADR-CL-036） |
| `cluster-leaf-faults` | 同上 + `--cluster-containers chaoslab-tls-nats-1,2,3,chaoslab-tls-leaf` | 20 calls PASS；kill leaf 后 leaf-only `unavailable`、hub 正常，重启恢复（ADR-CL-041） |
| `cluster-gateway` | `docker-compose.gateway.yml`，4 个 URL（A/B 各 2） | 16 calls PASS；A→B 独有 `/gw/GwEcho`、B→A service0、micro PING（ADR-CL-037） |
| `cluster-gateway-faults` | 同上 + 4 个 `--cluster-containers chaoslab-gw-a1,a2,b1,b2` | 40 calls PASS；B1/B2 分担、kill B1 接管、重启恢复（ADR-CL-038） |
| `cluster-tls-gateway` | `docker-compose.tls-gateway.yml`，4 个 `tls://` URL + `--cluster-ca/--cluster-cert/--cluster-key` | 16 calls PASS（seed1/seed2）；无客户端证书与无 CA 连接被拒、mTLS 双向 gateway、micro PING/STATS（ADR-CL-044/049） |
| `cluster-cert-rotation` | 同上 + 4 个 gateway 容器名；要求 `ca.key` 在 CA 同目录 | 16 calls PASS（seed1/seed2）；先同 CA 叶证书轮换，再生成新 CA+server/client 全套证书轮换；校验 A1/B1 呈现新序列号、旧 CA/旧客户端被拒、新 CA gateway 双向调用与 `$SRV.PING` 成功，结束恢复全部证书（hash 一致，ADR-CL-050/057） |

## 4. 版本矩阵与受限资源

| 维度 | 配置 | 实测结果 |
| --- | --- | --- |
| 当前版本 N | `nats:2.15.4` | 上表全部集群/故障/TLS/gateway/轮换场景 |
| 最近版本 N-1 | `NATS_IMAGE=nats:2.14.11` | `cluster-smoke` 72、`cluster-tls-leaf` 16、`cluster-gateway` 16、`cluster-tls-gateway` 16、`cluster-cert-rotation` 16 calls 全部 PASS（ADR-CL-060） |
| 最近版本 N-2 | `NATS_IMAGE=nats:2.12.15` | `cluster-smoke` 72、`cluster-tls-leaf` 16、`cluster-gateway` 16、`cluster-tls-gateway` 16、`cluster-cert-rotation` 16 calls PASS（ADR-CL-058；NATS 跳过 2.13 无发布版本，故 N-2 为 2.12.15） |
| 历史版本（不在支持矩阵） | `nats:2.11.17-alpine`/`2.10.22`/`2.9.25`/`2.8.4` | 早期向下兼容观察见 ADR-CL-046/051/057/058/060；2.9.25 `cluster-tls-leaf` leafnode loop、2.8.4 `cluster-smoke` duration 解析为历史边界，不再作为支持/修复目标（ADR-CL-064） |
| 受限资源 | `docker-compose.yml` + `docker-compose.resources.yml`（`mem_limit: 64m`、`cpus: 0.25`、`pids_limit: 64`、`nofile 1024/1024`） | `cluster-smoke` 72 calls PASS，`docker inspect` 确认限制生效（ADR-CL-051） |
| 更严格资源矩阵 | `docker-compose.strict.yml`（`STRICT_MEM_LIMIT`/`STRICT_CPUS`/`STRICT_PIDS_LIMIT`/`STRICT_NOFILE`） | 32m/0.1CPU/32pids/64nofile PASS；6m 内存、8 pids、32 nofile、0.01 CPU 各自 `cluster-smoke` 72 calls PASS；4 pids 启动失败（Go runtime 线程创建失败 exit 2）；8/16 nofile 容器 init 失败 `too many open files`；6m 空闲/smoke 不 OOM（ADR-CL-054） |
| OOM kill 与恢复 | `STRICT_MEM_LIMIT=6m` + `go run deploy/docker/oom_flood.go`（stalled raw subscriber + 64KiB PUB 洪泛） | 发布约 427 条后 `chaoslab-nats-1` `OOMKilled=true exit=137`；`docker start` 后 `cluster-smoke` 72 calls 重新 PASS（ADR-CL-061） |
| 进程级 fd 耗尽 | `docker-compose.process-limits.yml` + `NATS_IMAGE=nats:2.15.4-alpine` + `NATS_PROC_NOFILE` | 16：容器启动但 NATS `accept4: too many open files`，`cluster-smoke` 连接超时失败；24：72 calls PASS；32 正常启动（ADR-CL-060） |
| netns/veth WAN 仿真 | WSL2 `bash deploy/wsl/netns-wan.sh`（无需 sudo，`unshare -rnm` + bridge/veth + `tc netem` 20ms±5ms 每宿主） | 3 节点 cluster + 客户端独立 netns，`cluster-smoke` 72 calls PASS、known-boundaries=0、wall 14.8s，平均调用 127.5ms（min 68.2 / max 363.6），节点名 wan-s1/wan-s2/wan-s3；本地仿真非物理跨主机（ADR-CL-060） |
| route 端口选择性过滤 | WSL2 `bash deploy/wsl/netns-route-port.sh`（`tc prio` + `u32` 仅匹配 TCP 6222 进出，`netem loss 100%`）；Docker `cluster-link-faults`（node-2 sidecar 同规则） | netns：直连 wan-s2:4222 返回 `pong`，经 wan-s1:4222 跨节点请求失败 `no responders available for request`；Docker：跨节点 4 次干净失败、node-2 4222 直连 4/4 成功、恢复后跨节点成功，seed1/seed2/`-race` 均 PASS（ADR-CL-062/063） |
| 最近 N-2 headers/max_payload 探针 | `pwsh -NoProfile -File deploy/docker/version-matrix.ps1`（`cmd/versionprobe`，默认 3 个版本） | 2.12.15/2.14.11/2.15.4 结果一致：`max_payload=1048576`、`headers=true` 且 header 往返成功、无响应者映射 `nats: no responders available for request`、本地超限拒绝 `nats: maximum payload exceeded` 后连接存活、raw 超限收到 `-ERR 'Maximum Payload Violation'` 后连接关闭；默认 max_payload 下未观察差异（ADR-CL-062/064） |
| 最近 N-2 cluster-reload/max_payload | `cluster-reload`（`nats-1.conf` 对应容器 SIGHUP 降为 65536 再恢复） | 2.12.15/2.14.11/2.15.4 各跑 seed1/seed2：每次 4 calls、3 checks PASS、strict/lenient PASS、known-boundaries=0；降到 65536 后小调用 ok、96 KiB 返回 `unavailable`/`NATS connection closed`，恢复配置后新连接 96 KiB 成功；`max-payload` 窗口约 1s，三版本行为一致（ADR-CL-065） |
| 极端 CPU 饥饿 | Docker `cpus=0.001`；`docker-compose.cpu-quota.yml`（`cpu_period=1000000`/`cpu_quota=1000` = 0.001 CPU）；`STRICT_CPUS=0.01` + 容器同 cgroup 内 alpine shell busy loop 1/2 个每节点；`docker-compose.scheduler-starvation.yml`（NATS 与 stress 同 CPU0，weight 2 vs 262144） | `cpus=0.001` 被 cgroup 拒绝（`cpu.max: invalid argument`）；0.001 硬配额容器 Up 但 `cluster-smoke` setup exit 2、0 calls（dial i/o timeout 或 handshake EOF），`docker update` 提到 0.01 CPU 后同容器 72 calls PASS、wall 4.7s；1 burner/node：72 calls PASS，wall 42.4s、avg 413.2ms/max 1299.6ms，恢复 wall 5.3s；2 burners/node：61 ok + 11 `deadline_exceeded`，wall 94.5s，13 预期 findings，NATS 存活，杀 burner 后 72/72 PASS、wall 5.9s；CFS 权重饥饿：setup exit 2、0 calls（dial i/o timeout），移除 stress 后同容器 72 calls PASS、wall 3.5s（ADR-CL-065/066） |
| 信号 | Linux/WSL `TestNatsProcessSignalsGracefulExit`；chaoslab 对 SIGTERM/SIGINT 处理 | nats-server 接收 SIGTERM/SIGINT 后退出且端口释放；chaoslab `soak` 运行中收到 SIGTERM/SIGINT 后正常收尾并写出完整 artifacts、exit 0、teardown-complete；Windows 无进程信号投递能力，测试跳过（ADR-CL-054） |

## 5. 已知 finding 状态

当前 `docs/findings/` 共 9 条：7 条 bug（F-001/F-002/F-003/F-006/F-007/F-008/F-009，均已修复并有最小复现）与 2 条 hardening（F-004/F-005，已修复）。后续运行中确认的行为边界（如连接丢失残留、握手/响应帧丢失、ACL publish 拒绝在 NATS 侧异步表现等）按 `known-boundary` 记录，不重复登记为 finding；分类标准见 [findings/README.md](findings/README.md)。

## 6. 未验证边界

以下项目未在 `chaoslab` 实际验证，不得写成已验证：

- **跨主机 WAN**：已做 WSL2 netns + veth + `tc netem` 的本地 WAN 仿真（ADR-CL-060），但物理多主机/真实外部 WAN 仍未验证。
- **低于 0.001 CPU 的硬配额与非 Docker CFS 调度**：已覆盖 0.01 CPU 空闲、同 cgroup 1/2 个 CPU burner 的极端饥饿/恢复，显式 `cpu_period=1000000`/`cpu_quota=1000` 的 0.001 CPU 硬配额（容器 Up 但 setup 失败，提到 0.01 CPU 恢复），以及 Docker CFS 权重饥饿（NATS weight≈1 vs stress weight 10000，移除 stress 恢复，ADR-CL-065/066）；低于 0.001 CPU 的硬配额受 cgroup 最小 quota 1ms/最大 period 1s 限制，宿主机内核/实时调度级饥饿未验证。
- **SIGTERM/SIGINT 平台专项**：Linux/WSL 已验证 nats-server 与 chaoslab 的 SIGTERM/SIGINT 退出/收尾；Windows 不支持进程信号投递，仍使用 Kill fallback。
- **其他 NATS 版本**：当前支持矩阵收敛为最近 N-2：`2.15.4`/`2.14.11`/`2.12.15`（NATS 跳号跳过 `2.13`，没有发布版本，因此 N-2 为 `2.12.15`）；三者在默认配置下 `headers`/`max_payload`/no-responders/超限拒绝探针结果一致，且 `cluster-reload` 自定义 `max_payload` 降级/恢复行为一致（ADR-CL-062/064/065）；更老版本（2.11 及以前）仅保留历史观察，不在支持矩阵，也不作为修复目标。
- **4h 以上 soak**：30m、2h、4h 有界内存流式 soak 均已通过；更长时长未验证。
- **client-stream 尾部丢失**：连接丢失下尾部 `msg` 帧丢失而 `close-send` 到达时服务端无可观察序号缺口，会按已收前缀成功应答；已归类为 `connection-loss-client-stream-tail` known-boundary，并有确定性代理丢帧回归 `repro/clientstreamtail`（ADR-CL-062）；需要端到端保证时使用 JetStream/幂等键。
