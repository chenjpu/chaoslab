# ChaosLab

ChaosLab 是 `connectnats-go` 的独立混沌测试工程，公开仓库位于 <https://github.com/chenjpu/chaoslab>。它通过本地 `replace` 指向 `../connectnats-go`，不修改被测仓库的线协议、Go API 和选项默认值，也不默认纳入被测仓库的 `go test ./...`。

当前版本：`v0.1.0`（2026-12-31，首个公开版本）；变更与已知边界见 [CHANGELOG.md](CHANGELOG.md)，完整验证矩阵见 [docs/verification.md](docs/verification.md)。

克隆时把被测仓库放在同级目录 `connectnats-go`：

```sh
git clone https://github.com/chenjpu/chaoslab.git
git clone https://github.com/chenjpu/connectnats.git connectnats-go
```

目标不是验证业务代码，而是让被测框架在真实 NATS 进程、流式/非流式调用、多个服务、并发负载与运行中故障下暴露自身问题；每次运行都落盘可复现的调用账本、故障时间线、指标、资源快照和双口径 oracle 判定。

## 快速开始

要求：

- Go 1.27+（Windows 上使用 Go 1.28rc1，WSL 上使用 Go 1.27.3）。
- 本地 `nats-server` 二进制（当前验证版本 v2.15.4），放在 `bin/nats-server`（Windows 为 `bin/nats-server.exe`），或用 `CHAOS_NATS_SERVER` 指定路径。

构建本地 `nats-server`（在仓库根目录执行）：

```sh
GOBIN=$PWD/bin go install github.com/nats-io/nats-server/v2@v2.15.4
```

运行：

```sh
go run ./cmd/chaos list
go run ./cmd/chaos run --scenario smoke --seed 1
go run ./cmd/chaos run --scenario light --seed 1 --duration 60s
go run ./cmd/chaos run --scenario light --seed 2 --out artifacts/light-seed2
go run ./cmd/chaos run --scenario light --seed 1 --faults none --out artifacts/baseline
go run ./cmd/chaos recheck --artifacts artifacts/light-seed2
```

`recheck` 不重跑场景，只流式读取已有 `calls.jsonl` 及同目录的 `summary.json`/`resources.json`/`faults.jsonl`/`metrics-*.json`/`micro-checks.json`/`cancel-checks.json`，用当前 oracle 重新判定并写出新的 `summary.json` 与 `report.md`：

- `--artifacts`：已有产物目录（必填）。
- `--out`：重评输出目录；默认 `<artifacts>/recheck`，不覆盖原产物。
- 旧产物没有 `cancel-checks.json` 且包含 `expect_cancel` 调用时，仅跳过 cancel 校验并在 warnings 中注明，不伪造缺失观测。
- 退出码与 `run` 相同：0 通过，1 存在 strict/lenient finding，2 读取/参数错误。

`run` 的参数：

- `--scenario`：`smoke`、`light`、`heavy`、`opening-cancel`、`late-frame`、`credit-stall`、`slow-consumer`、`restart-opening`、`cancel-loss`、`callback-panic`、`protocol-adversarial`、`resource-limits`、`replica-failover`、`reconnect-patterns`、`burst`、`compound-faults`、`cluster-smoke`、`cluster-faults`、`cluster-network-faults`、`cluster-reload`、`cluster-auth`、`cluster-tls-leaf`、`cluster-gateway`、`cluster-tls-gateway`、`cluster-gateway-faults`、`cluster-link-faults`、`cluster-leaf-faults`、`soak`。
- `--seed`：确定性种子，默认 1。
- `--duration`：负载时长；省略时用 profile 默认值。
- `--workers`：并发负载 worker 数；省略时按 profile 选择。
- `--services`：服务数量 5..10；省略时按 profile 选择。
- `--call-timeout`：单次调用硬超时；省略时 smoke/light 8s、heavy 30s。
- `--settle`：最后一个故障结束后的静默等待；省略时 smoke 1s、light 2s、heavy 3s。
- `--drain-window`：无连接丢失故障时每流排空观察窗口，默认 5s（至少 100ms）。
- `--connection-drain-window`：本次运行含 `proxy-cut`/`proxy-flap`/`nats-kill`/`nats-stop`/`max-payload` 连接丢失故障时使用的更宽排空窗口，默认 10s。
- `--faults`：逗号分隔的故障列表，`none` 表示不注入；省略时 smoke 使用 `proxy-delay,service-shutdown`，light/heavy 使用全部当前故障。
- `--frame-faults`：分号分隔的帧级规则；每条规则是逗号分隔的 `key=value`，键支持 `direction`（`c2s`/`s2c`/`both`，默认 `both`）、`action`（`delay`/`drop`/`duplicate`/`reorder`/`partial`/`mutate`）、`frames`、`procedures`、`methods`、`streams`（后四项用 `|` 分隔）、`delay`、`chunk`、`count`、`arm_at`（`open`/`ready`/`first-msg`/`close-send`/`end`/`cancel`）；`mutate` 还支持 `set_header`/`append_header`（`Name:Value`，多个用 `|` 分隔）、`remove_header`（`|` 分隔）与 `payload`（替换载荷）。
- `--cluster-urls`：逗号分隔的外部 NATS 集群 URL，仅 cluster 场景使用；设置后跳过本地 `nats-server` 与 loopback 代理。
- `--cluster-containers`：与 `--cluster-urls` 顺序对应的一次性 Docker 容器名，仅 `cluster-faults` 使用。
- `--cluster-net-containers`：与 `--cluster-urls` 顺序对应的网络命名空间 sidecar 名，仅 `cluster-network-faults`/`cluster-link-faults` 使用。
- `--cluster-configs`：与 `--cluster-urls` 顺序对应的宿主机 `nats.conf` 路径，仅 `cluster-reload`/`cluster-auth` 使用。
- `--cluster-ca`：宿主机 CA 证书路径，`cluster-tls-leaf`/`cluster-leaf-faults`/`cluster-tls-gateway` 用于验证 `tls://` 集群 URL。
- `--cluster-cert` / `--cluster-key`：mTLS 客户端证书与私钥路径，`cluster-tls-gateway`/`cluster-cert-rotation` 使用（必须与 `--cluster-ca` 同时提供）。
- `--stream-ledger`：不把完整调用账本保留在内存，改为流式读取 `calls.jsonl` 做 oracle 评估；`soak` 默认启用。
- `--out`：产物目录；省略时写入 `artifacts/<scenario>-seed<seed>-<UTC时间>`。

退出码：0 表示 strict 与 lenient 均通过；1 表示存在 oracle finding；2 表示参数或 harness 运行错误。

## 场景与负载

| 场景 | 时长 | 并发 | 服务数 | 负载特征 |
| --- | ---: | ---: | ---: | --- |
| `smoke` | 20s | 6 | 5 | 小 payload（≤1 KiB），流 1–6 条，用于快速验证 |
| `light` | 60s | 5–20 | 5–10 | payload ≤4 KiB，流 1–8 条（含 0 条流），默认全部当前故障 |
| `heavy` | 5m | 64–256 | 5–10 | payload 0–257 KiB 为主并夹杂 2% 的 1 MiB；流 10–200 条、payload ≤2 KiB |
| `opening-cancel` | 10s | 8 | 5 | 定向 opening 握手取消：延迟 `server->client` 的 `ready`，循环覆盖阻塞 Receive/Send、Close、deadline、Transport.Close/Shutdown |
| `late-frame` | 10s | 5 | 5 | 定向终态后迟到帧：按 procedure 延迟 `ready` / `headers` / `msg` / `end`，覆盖取消/Close 后迟到帧与元数据不可见性 |
| `credit-stall` | 8s | 4 | 5 | 定向 credit 丢弃/延迟：窗口耗尽超时、ping 携带累计 credit 恢复、双向批量请求后 credit 阻塞 |
| `slow-consumer` | 8s | 2 | 5 | 定向慢消费者：单流队列溢出与共享响应池丢弃，校验爆炸半径、恢复调用与资源归零 |
| `restart-opening` | 10s | 4 | 5 | 定向 opening 阶段停止/重启：延迟 `ready` 80ms，覆盖 `Transport.Close`/`Shutdown`（含到期）、替换 Transport、Close 后立即断连与真实连接丢失 |
| `cancel-loss` | 8s | 4 | 5 | 定向 cancel 丢弃/延迟：400ms keepalive 边界、客户端资源释放、终态错误码与同 Transport 控制调用 |
| `callback-panic` | 10s | 2 | 5 | 定向用户 hook panic 矩阵：handler/codec/compressor/Metrics/logger/interceptor 的客户端与服务端 panic、清理与指标配对 |
| `protocol-adversarial` | 10s | 2 | 8 | 定向协议对抗：重复 ready、ready 前 headers/msg、迟到 headers/元数据、序号缺口/重复/乱序/倒退、非法 credit、坏 end/trailer（CRLF/NUL）、缺/重 header、非法 codec/procedure/inbox、无 header 能力、503 no-responders、NATS status 混淆、`ErrMaxPayload` 控制帧降级 |
| `resource-limits` | 10s | 2 | 5 | 定向资源与选项矩阵：并发槽/一元 deadline 准入、读写/发送/头/流字节预算、窗口/stream budget/send stall/idle/keepalive/max call duration、codec/压缩/元数据/帧头预算，共 34 个 variant，逐调用断言预期错误码与资源归零 |
| `replica-failover` | 10s | 1 | 5 | 定向多 mount / queue group / replica failover / micro 一致性：双 mount 分布、主 mount `Shutdown` 后 replica 接管、remount 新 generation 路由与 `$SRV.PING/INFO/STATS` 对账（固定 3 轮） |
| `reconnect-patterns` | 10s | 1 | 5 | 定向重连与断网模式：超过 `MaxReconnects` 的长断网与挂起调用、双 loopback endpoint failover、重连风暴 + replica 成员变化、`Transport.Close`/`Shutdown` churn 与恢复 |
| `burst` | 10s | 2 | 5 | 定向负载形状矩阵（固定 2 轮）：零消息 server/client/bidi 流、unary 0/1 字节与 1 MiB payload、512/256/128 条长流、6 形状并发混合 |
| `compound-faults` | 10s | 2 | 5 | 定向重叠/复合故障（固定 2 轮）：`proxy-delay+client-cancel`、`proxy-flap+service-shutdown`、`proxy-bandwidth+client-restart`，记录 `overlap_with` 与 `fault-overlap` 事件 |
| `cluster-smoke` | 10s | 1 | 5 | 外部 NATS 集群只读冒烟（需 `--cluster-urls`）：跨节点四形状 RPC、queue-group 分布、micro `$SRV.PING/INFO/STATS` 与 STATS/metrics 对账；不启动本地 NATS/代理 |
| `cluster-faults` | 10s | 1 | 5 | 外部 Docker 集群故障（需 `--cluster-urls` 与 `--cluster-containers`）：replica 节点 kill/优雅 stop/lame-duck（SIGUSR2）/start 后重新加入 queue group，primary 节点优雅 stop 时 replicated 调用由 replica 接管、non-replicated 返回 `unavailable`，恢复后路由与 micro 对账 |
| `cluster-network-faults` | 10s | 1 | 5 | 外部 Docker 集群网络故障（需 `--cluster-urls` 与 `--cluster-net-containers`）：node-2 网络断开隔离/恢复后的 queue-group 验证，以及全节点 `tc netem` 80ms±10ms/2% loss 延迟丢包与清理恢复 |
| `cluster-reload` | 10s | 1 | 5 | 外部 Docker 集群配置重载（需 `--cluster-urls`/`--cluster-containers`/`--cluster-configs`）：编辑宿主机配置 + SIGHUP 降低 `max_payload` 后 96 KiB 请求被拒绝、恢复配置后重新成功 |
| `cluster-auth` | 10s | 1 | 5 | 外部 Docker 集群 ACL/auth 重载（需 `--cluster-urls`/`--cluster-containers`/`--cluster-configs`）：limited 用户初始/重载 publish 权限、密码轮换 secret1→secret2、错误密码拒绝且不回显凭据、`nosub` 用户 response pool 订阅被拒映射 `permission_denied`，恢复配置后数据面仍成功 |
| `cluster-tls-leaf` | 10s | 1 | 5 | TLS hub 集群 + leafnode 桥接（需 4 个 `tls://` URL 与 `--cluster-ca`）：hub 客户端经 leafnode 调用 leaf 独有服务、leaf-only 客户端调用 hub 服务、`$SRV.PING` 经 TLS monitor 校验 |
| `cluster-gateway` | 10s | 1 | 5 | 两个独立 NATS cluster 通过 gateway 互联（需至少 4 个 URL，前 2 个为 A 集群、后 2 个为 B 集群）：A 客户端经 gateway 调用 B 独有服务、B 客户端调用 A 服务、`$SRV.PING` 校验 |
| `cluster-tls-gateway` | 10s | 1 | 5 | mTLS 双集群 gateway（需 4 个 `tls://` URL 与 `--cluster-ca`/`--cluster-cert`/`--cluster-key`）：无客户端证书与不受信任 CA 连接必须被拒；持证客户端经 TLS gateway 双向调用、`$SRV.PING` 校验 |
| `cluster-cert-rotation` | 10s | 1 | 5 | TLS 叶证书与 CA 根证书轮换（需 4 个 `tls://` URL、`--cluster-ca`/`--cluster-cert`/`--cluster-key` 与 4 个容器名，且 `ca.key` 位于 CA 同目录）：同 CA 叶证书轮换 + SIGHUP 重载，再生成新 CA/server/client 全套证书轮换并验证旧 CA 被拒、新 CA 双向 gateway 调用与 micro 发现；结束恢复原证书 |
| `cluster-gateway-faults` | 10s | 1 | 5 | gateway 双集群节点故障（需 4 个 URL 与匹配容器）：B1/B2 分担 `/gw/GwEcho` queue group，kill B1 后由 B2 接管、重启后恢复分担与 micro discovery |
| `cluster-link-faults` | 10s | 1 | 5 | 定向链路故障（需 `--cluster-urls`/`--cluster-net-containers`）：仅 node-2 网络命名空间施加 netem delay/loss/reorder、tbf 带宽限制与仅 TCP 6222 的 route-port 过滤，验证跨节点调用延迟/失败与 4222 直连成功及恢复 |
| `cluster-leaf-faults` | 10s | 1 | 5 | TLS leafnode 故障（需 4 个 `tls://` URL、`--cluster-ca`、匹配容器）：kill leaf 后 leaf-only 调用不可用而 hub 正常，重启后恢复 hub→leaf 路由与 micro 发现 |
| `soak` | 30s | 4 | 5 | 周期混合负载 + 轮换 `proxy-delay`/`client-restart`/`service-shutdown`/`proxy-flap` 故障循环，输出 `soak-samples.json`（goroutine/fd/heap/活动流/活动 handler/账本行/NATS 连接与订阅）与恢复、资源漂移断言 |

`late-frame` 是定向场景：setup 按 procedure 对 server-stream `Count` 分别延迟 `server -> client` 的 `ready`（`/svc01/Count`、`/svc02/Count`）、`headers`（`/svc03/Count`）、`msg`（`/svc04/Count`）或 `end`（`/svc05/Count`）50ms；`Count` handler 在首条响应前显式 `SendHeaders`，使 `headers` 成为独立帧。worker 轮转 5 种终止变体（`late-ready-cancel`、`late-ready-close`、`late-headers-cancel`、`late-msg-cancel`、`late-end-cancel`），在 ready 后或 opening 中取消/Close 时触发终态，让对应迟到帧在终态之后到达；调用记录标记 `ExpectNoHeader`/`ExpectNoTrailer`，oracle 对可见的迟到 header/trailer 报 `late-response-header-visible` / `late-response-trailer-visible`（strict 与 lenient 都失败）。该场景同样管理自己的注入，拒绝非空 `--faults` 与 `--frame-faults`。

`opening-cancel` 是定向场景：setup 通过帧级规则只延迟 `server -> client` 的 `ready` 50ms；worker 按 seed 轮转 8 种终止变体（`receive-ctx-cancel` / `receive-close` / `receive-deadline` / `send-ctx-cancel` / `send-close` / `send-deadline` / `transport-close` / `transport-shutdown`），`Receive` 变体走 server-stream 100 条消息的 `Count`，`Send` 变体走 client-stream `Collect` 的第二次 `Send`，Transport 变体为每次调用创建独立连接/Transport 后执行 `Close` 或 2s 限时 `Shutdown`。每个调用记录期望码（`canceled` / `deadline_exceeded`），oracle 校验错误码、服务端 cancel/流排空、metrics 生命周期、micro 发现与资源基线；worker 按 `2 × readyDelay × workers` 节流，避免共享连接上延迟的 `ready` 排队超过宽限期。该场景管理自己的故障注入，省略或传 `--faults none`，不能同时指定 `--faults` 或 `--frame-faults`。

`credit-stall` 是定向场景：setup 以帧级规则丢弃 `client -> server` 的 `credit` 帧（`/svc01/Count`、`/svc02/Count`、`/svc01/Echo`），并把 `/svc03/Count` 的 `credit` 延迟 100ms。worker 轮转 4 种变体：`credit-drop-timeout`（server-stream 100 条消息、默认窗口 16，只收到 16 条后因 credit 被丢弃阻塞并以 `deadline_exceeded` 结束）、`credit-ping-progress`（独立客户端启用 80ms/2s keepalive，独立 credit 帧被丢弃后由 ping 携带累计 `Connect-Consumed` 恢复并完成 32 条）、`credit-delay-progress`（延迟的 credit 仍在 100ms 后到达并完成 32 条）、`bidi-credit-drop`（独立客户端 `WithWindow(16)`，先批量发送 32 条请求再接收响应；响应 credit 以独立 `credit` 帧发出并被丢弃，服务端在 16 条响应后阻塞，调用以 `deadline_exceeded` 结束）。该场景管理自己的故障注入，拒绝非空 `--faults` 与 `--frame-faults`。

`slow-consumer` 是定向场景：运行期间把进程 `GOMAXPROCS` 临时设为 1（结束后恢复），放大 NATS 读协程、池 demux 与流 reader 之间的调度窗口；setup 只把 `/svc04/Count`、`/svc05/Count` 的 `server -> client` `ready` 延迟 100ms。两种变体都使用独立 NATS 连接/Transport（`WithWindow(0)` + `WithStreamMaxBytes(64 MiB)` + `WithReadBuffer(1)`，单流队列 1+8 槽，共享响应池最小 256 槽），在同一 Transport 上验证隔离：`stream-queue-overflow` 发送 200 条消息（低于池容量 256），只让目标流队列溢出并以 `data_loss` + `response queue overflowed` 失败，同时并发启动的新上下文控制流必须成功；`pool-drop-isolation` 发送 3000 条消息（高于池容量 256），填满共享响应池并以 `data_loss` + `response inbox pool dropped N messages` 失败，同 Transport 上先建立并空闲等待的 sibling bidi 流也必须被同一 `response inbox pool dropped` 中止（爆炸半径），静默 250ms 后同一 Transport 上的新调用必须成功（池不关闭且新调用可继续）；worker 随后在主客户端的 `/svc01/Count` 控制调用验证其他 Transport 不受影响。`calls.jsonl` 的错误消息区分单流溢出与池丢弃，`events.jsonl` 记录 `setup/scheduler`、`setup/frame-faults`、每次校验的 `load/flow-check` 与独立客户端上报的 `load/nats-error`。该场景同样拒绝非空 `--faults` 与 `--frame-faults`。

`restart-opening` 是定向场景：setup 只延迟 `server -> client` 的 `ready` 80ms，并为本场景的共享客户端、主/副本 mount 与独立 Transport 统一启用 200ms interval / 600ms timeout 的对称 keepalive（宽限期 `min(interval,5s)=200ms`），使停止动作落在 opening 内但早于宽限期结束；其他场景保持默认 30s/90s。每次调用使用独立 NATS 连接/Transport，4 worker 按 seed 轮转 6 种变体：`transport-close-ready` 与 `transport-shutdown-ready` 分别执行 `Transport.Close` / 2s 限时 `Shutdown`，宽限期内迟到的 ready 到达后客户端应发布 cancel，调用以 `canceled` + `transport is closed` 结束且服务端以 `canceled` 排空；`transport-shutdown-expired` 用 25ms 预算使 `Shutdown` 返回 `context.DeadlineExceeded` 但后台宽限期继续保留路由并完成 cancel/清理；`replace-transport` 在旧 Transport 停止前创建新连接/Transport/Client，旧调用结束后新 Transport 上的 `/svc01/Count` 4 条控制调用必须成功；`close-flush-reset` 在 `Transport.Close` 返回后立即关闭底层连接，验证 Close 已 flush cancel 后才释放连接；`conn-reset` 在 opening 中直接关闭底层 `*nats.Conn` 模拟真实连接丢失，应以 `unavailable` + `NATS connection closed` 立即中止（无宽限期），同一 Transport 的新调用被拒绝为 `unavailable`，服务端只能在 keepalive 超时后以 `canceled` 释放且无 end 帧。`events.jsonl` 记录 `setup/frame-faults`、`setup/keepalive` 与 `load/flow-check`。该场景拒绝非空 `--faults` 与 `--frame-faults`。

`cancel-loss` 是定向场景：setup 丢弃 `client -> server` 的 `cancel` 帧（`/svc01/Count`、`/svc04/Count`、`/svc03/Echo`）并把 `/svc02/Count` 的 cancel 延迟 800ms，同时对共享客户端、mount 与独立 Transport 启用 100ms interval / 400ms timeout 的对称 keepalive。4 worker 轮转 4 种变体：`cancel-drop-server`、`cancel-delay-server`、`cancel-drop-bidi` 在 ready 后收到首条响应/回显后 `Close`，客户端应立即得到 `canceled` + `context canceled` 并同步释放本地流资源；被丢弃或晚于 keepalive 超时到达的 cancel 无法停止服务端 handler，服务端只在 400ms keepalive 超时后以 `canceled` 结束、不发送 end 帧并移除路由，迟到 cancel 被静默丢弃。`cancel-delay-server` 使用独立客户端连接，避免延迟帧阻塞共享连接的 c2s 管道；`cancel-drop-release` 在丢弃 cancel 后立即用同一共享 Transport 发起 `/svc05/Count` 4 条控制调用，必须成功。oracle 校验预期错误码/消息、两侧 metrics 守恒与最终 `Live=0`、micro STATS 对账与资源基线；`events.jsonl` 记录 `setup/frame-faults`、`setup/keepalive` 与 `load/flow-check`。该场景拒绝非空 `--faults` 与 `--frame-faults`。

拓扑由 seed 决定：每个服务都有 4 个基础 RPC 形态——`Ping`（unary）、`Collect`（client-stream）、`Count`（server-stream）、`Echo`（bidi）——并附加 `Fail`/`Panic`/`Slow`/`IgnoreCtx` 失败行为方法（`svc01` 始终包含全部四种，其它服务由 seed 选子集）。主 mount 启用 `WithMicroDiscovery` 并挂载全部服务；另外 1–2 个服务挂到非 micro 的 replica mount 上共享默认 queue group。最后一个服务的 discovery 身份覆盖 name/version/metadata。

为了让 heavy 场景中的 1 MiB 请求成功送达，harness 启动 `nats-server` 时通过生成的 `nats.conf` 设置 `max_payload: 8388608`。这是 NATS 服务端配置，不修改 `connectnats-go` 的默认值；后续的 `max_payload` 降级故障会显式用更低上限重启服务端。

## 当前故障

当前仅覆盖本地环境（单 NATS 进程 + loopback TCP 代理），默认 light/heavy 使用全部 13 个故障：

| 故障 | 注入方式 |
| --- | --- |
| `proxy-delay` | 代理上设置双向 75ms 单向延迟 + 最多 50ms 的 seed 抖动，结束后恢复链路 |
| `proxy-delay-c2s` | 仅 `client -> server` 方向 75ms 延迟 + 最多 50ms 的 seed 抖动；`server -> client` 保持无延迟 |
| `proxy-delay-s2c` | 仅 `server -> client` 方向 75ms 延迟 + 最多 50ms 的 seed 抖动；`client -> server` 保持无延迟 |
| `proxy-cut` | 代理关闭现有连接并拒绝新连接，结束后恢复；覆盖断链重连 |
| `proxy-bandwidth` | 代理限速 64 KiB/s（每个方向），结束后恢复链路 |
| `proxy-flap` | 代理按 140ms 断链 / 160ms 恢复循环抖动，结束后恢复链路 |
| `nats-kill` | 杀掉 `nats-server` 进程，保持下线一段时间后重启并等待所有连接重连 |
| `nats-stop` | 调用 `nats-server -sl stop=<pid>` 走优雅停止；Windows 上该命令返回 Access denied，harness 记录事件与警告后回退到 Kill，随后重启并等待重连 |
| `max-payload` | 用 `max_payload: 65536` 的配置重启 `nats-server`，窗口内同步发送 96 KiB 超限探针，结束后恢复 8 MiB 基线配置 |
| `service-shutdown` | 对主 mount 调用 `Service.Shutdown`，保持下线一段时间后重新 `Mount` 并重新发布 micro discovery（新 generation side） |
| `client-cancel` | 每次调用按 seed 交替在 0–3ms 取消或设置 deadline，窗口结束恢复普通调用 |
| `client-restart` | 新建 NATS 连接/Transport/Client 并原子替换，随后 `Close` 旧 Transport，窗口结束沿用新客户端 |
| `client-shutdown` | 与 `client-restart` 相同的替换流程，但对旧 Transport 调用带 2s 超时的 `Shutdown` |

每个故障窗口期间，除负载 worker 外还有 `faultProbeLoop` 持续发送 unary/client-stream/server-stream/bidi 探针（`max-payload` 窗口额外发送 96 KiB 超限探针），保证短窗口或断连导致 worker 被占满时仍有每类调用落在窗口内；`probeWG` 在 teardown 前等待这些探针结束。每个故障结束后会等待 `--settle`，再执行恢复探针、96 KiB 大消息恢复探针与失败行为探针。故障窗口记录在 `faults.jsonl`，失败/恢复过程记录在 `events.jsonl`。

代理还提供帧级故障 API 与 `--frame-faults` CLI 规则：`Proxy.SetFrameFaults` 解析 NATS `HPUB`/`HMSG` 中的 `Connect-Frame`、`Connect-Procedure`、`Connect-Stream` 与 `Connect-Request-Subject`，并跨帧关联 stream token → procedure/method；可按方向、帧名（`open`/`ready`/`headers`/`msg`/`credit`/`ping`/`close-send`/`end`/`cancel`）、procedure、method 与 stream 过滤。动作支持 `FrameDelay`、`FrameDrop`、`FrameDuplicate`、`FrameReorder`、`FramePartial`、`FrameMutate`；`FrameMutate` 通过 `SetHeaders`/`AppendHeaders`/`RemoveHeaders`/`ReplacePayload` 重建 `HPUB`/`HMSG` 头块与长度。可配置 `Delay`、`ChunkSize`、`Count`、`PerStreamCount`（按 stream token 分别计数），以及 `ArmAt`（在 `open`/`ready`/`first-msg`/`close-send`/`end`/`cancel` 里程碑被同 stream 观察到后才启用规则）；`SetMilestoneHandler` 可订阅里程碑事件，启用 `arm_at` 时 Runner 只把命中规则的里程碑写入 `events.jsonl`。`SetHeaderlessInfo` 可让新建的 NATS 连接收到 `headers:false` 的 `INFO`，用于模拟无 header 能力；非 NATS 流量与未完成控制行按透传处理。示例：`--frame-faults 'direction=s2c,action=delay,frames=ready,procedures=/svc01/Count,delay=10ms,arm_at=open; direction=c2s,action=drop,frames=cancel,methods=Echo,count=1; direction=s2c,action=mutate,frames=end,payload=not-json'`。

`callback-panic` 是定向场景：每次调用为该 variant 建立独立服务子树（`callbackpanic.wNNcNNNNN/vNN`）、服务端/客户端连接与 Mount/Transport，覆盖 24 种用户 hook panic：
- server handler panic（四类 RPC 形状）与服务端拦截器 panic：客户端得到固定 `internal` + `panic in server`，错误消息不包含 `SECRET-PANIC-VALUE-*` 哨兵；handler 仍触发退出记录。
- server/client codec（`MarshalWrite`/`UnmarshalRead`）与 compressor（`Compress`/`Decompress`）panic：服务端路径回落为固定 `Internal` 并清理；客户端路径按库契约先清理流/路由/名额再把 panic 原样抛给调用方，场景恢复后在同一 Transport 上执行一次后续调用并验证成功。
- server/client Metrics 四个回调（`StreamStarted`/`StreamReady`/`StreamEnded`/`CreditBlocked`）panic：运行期回调被隔离且调用继续；客户端构造期 `StreamStarted` panic 按契约清理后重抛、`StreamEnded` 仍配对；`CreditBlocked` 通过窗口 1 或慢读 handler 稳定触发。
- server logger handler panic（handler panic 日志路径）与 client logger handler panic（metrics 回调 panic 日志路径）：日志边界 recovery 生效，调用继续或按固定 `Internal` 结束。
- 每个 variant 用 `connectnats.NewStreamTracker` 包装服务端/客户端 Metrics 并注册到 `r.metrics` 的 `server:callback`/`client:callback` side，调用后等待 `Live==0` 且 `Started==Ended`；`events.jsonl` 的 `load/callback-check` 记录各回调命中次数、配对计数、后续调用结果；服务端 handler 继续受 `handler-not-exited` 断言约束。客户端 codec/compressor/构造期 Metrics/interceptor panic 属于契约内“调用方可见的 panic”：场景在调用边界 recover 并断言 panic 值精确匹配哨兵、验证无流泄漏后，用合成的 `Internal` + `expected client hook panic` 记账；运行期 Metrics/logger panic 与服务端 panic 不得逃逸到进程层。该场景拒绝非空 `--faults` 与 `--frame-faults`。

`protocol-adversarial` 是定向场景：默认 8 个服务，setup 按 procedure 安装帧级规则；为消除 reorder 持有帧被并发流提前冲刷的竞态，场景内调用串行执行。服务端/客户端统一启用 100ms/400ms 对称短 keepalive，使客户端在协议错误后未发 cancel 的服务端流在 keepalive 超时后正常释放，避免把协议对抗结果误判为泄漏。场景把 `nats-server` 的 `max_payload` 设为 4096（写入 `setup/nats-max-payload` 事件），以便用一次超长 procedure 稳定触发 `ErrMaxPayload` 控制帧降级。27 个 variant：
- 客户端侧畸形服务端帧：`headers-before-ready`（`ready` reorder 到 `headers` 后）、`msg-before-ready`（bidi `ready` 被首条 `msg` 抢先）、`headers-after-first-msg`（`headers` reorder 到首条 `msg` 后）、`response-metadata-after-first-msg`（后续 `msg` 追加 `Connect-Res-Late`）、`bad-end-payload`（`end` 载荷改为 `not-json`）、`end-trailer-crlf` / `end-trailer-nul`（`end` metadata 值含 JSON 解码后的 CR/LF 或 NUL）、`sequence-gap` / `sequence-duplicate` / `sequence-reorder` / `sequence-regression`（bidi 批量请求后对 s2c `msg` 丢/复制/重排/把第二条序号改回 1，期望 `data_loss` + `sequence gap`；复制第二个 `msg` 以绕过首条响应 metadata 封口）、`duplicate-ready`、`client-missing-seq-header`（s2c `msg` 去掉 `Connect-Seq` → `internal`）、`invalid-credit-to-client`（s2c `credit` 的 `Connect-Consumed` 改为 999 → `data_loss`）、`invalid-credit-server-missing-header`（c2s `credit` 去掉 `Connect-Consumed` → `internal`）、`bad-ready-codec`（`ready` codec 改成 json）、`ready-outside-inbox`（`ready` 请求 subject 改成 `$SYS.bad`）。
- 服务端侧畸形客户端帧：`server-unknown-frame`（c2s `msg` 帧名改成 bogus）、`server-unknown-codec`（`open` codec 改成 thrift）、`server-duplicate-scalar-header`（追加第二个 `Connect-Timeout-Ms`）、`server-invalid-procedure`（`open` procedure 改成另一 subject）、`server-missing-stream-header`（移除 `Connect-Stream`）、`server-missing-version-header`（移除 `Connect-Protocol-Version`）。
- 能力与状态处理：`no-header-support` 在建立独立客户端时由代理把 `INFO` 的 `headers` 改为 `false`，`nats.go` 发布带 header 的请求返回 `ErrHeadersNotSupported`，调用应为 `unimplemented` + `does not support headers`；`status-confusion` 用脚本化对端在 `connect.rpc.scripted.Status` 回复同时带 `Status: 503`/`Description` 与 `Connect-Error-Code: invalid_argument` 的消息，客户端必须优先按 NATS 状态映射为 `unavailable` + `NATS status 503: No Responders`，不能被普通 Connect 错误混淆；`no-responders` 对无订阅的 `/noresponder/Missing` 发一元调用，验证 NATS 503 映射为 `unavailable` + `NATS status 503`。
- 控制帧降级：`server-reject-downgrade` 把 client-stream `open` 的 `Connect-Procedure` 改为约 2.5 KiB 的不匹配 procedure；拒绝文案同时嵌入 procedure 与映射 subject，使 `end` 帧超过 4096 字节的 `max_payload`，服务端首次发布报 `ErrMaxPayload` 后以 code-only 载荷重试。调用记录断言 `invalid_argument` 且 `ExpectedErrorEmpty`（oracle 规则 `error-message-not-empty`）确认消息已被降级丢弃。
- 帧级代理新增 `FrameMutate`（`SetHeaders`/`AppendHeaders`/`RemoveHeaders`/`ReplacePayload`，重写 HPUB/HMSG 头块与长度）、`PerStreamCount`（`Count` 按 stream token 独立计数）与 `SetHeaderlessInfo`，用于每次调用精确命中目标帧。该场景拒绝非空 `--faults` 与 `--frame-faults`；显式 `--services 5/6` 时缺少对应服务 procedure 的 variant 自动跳过，`no-responders`/`status-confusion`/`no-header-support` 仍运行。终止后迟到帧不可见性由现有 `late-frame` 场景与 connectnats 单元测试覆盖；不可表示 trailer 键名被丢弃但不影响响应的细节仍由 connectnats 单元测试覆盖，本场景覆盖对端可见的 CR/LF/NUL metadata 值拒绝。

`resource-limits` 是定向场景：每次调用建立唯一服务子树（`limits.wNNcNNNNN/vNN`）与独立 NATS 连接/Mount/Transport，按四个矩阵组轮转 34 个 variant，并用独立的 `server:limits`/`client:limits` metrics side 与 `StreamTracker` 断言每次调用后 handler 退出、两侧 `Live==0` 且 `Started==Ended`。四个矩阵组：
- 并发与准入：服务端 unary/framed 共享 `WithMaxConcurrentCalls(1)` 槽且释放后可复用、客户端槽由未关闭流占用并在 Close 后释放、`WithUnaryDeadlineRequired` 仅拒绝无 deadline 一元调用且不占槽。
- 字节预算：`WithReadMaxBytes`/`WithStreamMaxBytes`/`WithSendMaxBytes` 的 12 字节有效 proto 边界（恰好成功、+1 字节 `resource_exhausted`）、请求/响应 `WithHeaderMaxBytes` 恰好命中预算与 +1/+6 字节拒绝、压缩阈值与 `WithSendMaxBytes` 组合（达到阈值时按压缩尺寸通过，阈值 +1 未压缩按明文尺寸拒绝）。
- 流控与计时：`WithWindow(1)` 阻塞第二次 `Send` 直到 credit、`WithWindow(0)+WithStreamMaxBytes(1 MiB)` 32 条突发、`WithWindow(0)+WithStreamMaxBytes(8)` 恰好 8 字节通过、open 内嵌 100 字节首消息超过 stream budget 8 在 handler 前拒绝、客户端/服务端 `WithSendStallTimeout`、`WithStreamIdleTimeout` 回收仅 ping 流且 handler ctx 为 `context.Canceled`、对称 keepalive 保持空闲流、一侧禁用 keepalive 使能侧 `unavailable`、`WithMaxCallDuration` 对忽略 ctx 的 handler 到期后仍占槽直到返回且迟到 `Send` 失败。
- codec/压缩/元数据/帧预算：JSON/proto 双 codec 往返、双向 gzip 压缩、未知请求/响应编码、坏 gzip 请求正文、多值/大小写/非法 base64 `-Bin` 元数据透传、原始重复大小写 header 拒绝、2048 字节响应 metadata 与三个 100 字节 headers 帧累积超 300 字节预算、500 字节 trailer 不受头预算限制、identity 编码 `msg` 携带 `Connect-Compressed: 1` 拒绝。
每个 variant 使用 `ExpectedCode`/`ExpectedErrorContains` 校验预期错误码与关键文案；成功 variant 继续匹配 digest、消息计数与响应 header/trailer；不归零时覆盖为 `internal` 并写入 `events.jsonl` 的 `load/limits-check`。构造期选项非法值校验仍由 `repro/optionmatrix` 探针覆盖（归 `hardening`），不在该场景内作为 bug 统计。该场景拒绝非空 `--faults` 与 `--frame-faults`。

`replica-failover` 是定向场景：固定执行 3 轮，在真实 NATS 单进程与共享客户端上验证多 mount 与 micro discovery 一致性。每轮先确认主 mount 与 replica mount 同时在线时 replicated service 的 32 次 `Ping` 由双方 queue group 成员共同分担；随后对主 mount 调用 `Service.Shutdown`，验证旧 generation 的 `$SRV.PING.<name>` 不再应答、replicated service 的 8 次调用全部由 replica 接管成功、非 replicated service 的 3 次调用返回预期 `unavailable`；再重新 `Mount` 主服务子树（含 micro），验证 generation 递增后 `$SRV.PING.<name>` 返回新的实例 ID 且 name/version 稳定、`$SRV.STATS.<name>` 新 generation 从 0 开始、2 次真实调用后 `Ping` endpoint `NumRequests==2`、新 generation 重新加入 queue group 分担 24 次 replicated 调用。结束时 8 个并发 `$SRV.PING` 必须返回同一当前 generation ID，未知 discovery 名称必须返回错误；最终 micro checks 与 oracle 继续校验全部服务 PING/INFO/STATS 并对账最终 generation 的 metrics side。内部断言以 `load/replica-check` 事件与合成 `MicroCheck` 失败呈现（`micro-check` 在 strict/lenient 同时失败）。该场景不注入代理/连接故障，跨机重连与 endpoint failover 留给 #22；拒绝非空 `--faults`/`--frame-faults`，详见 [ADR-CL-025](docs/decisions.md)。

`reconnect-patterns` 是定向场景，包含三段并记录合成故障窗口（`faults.jsonl`）供双 oracle 判定：
- 长断网：独立客户端配置 `nats.MaxReconnects(2)` 与 40ms 重连间隔，`Slow` unary 挂起后切断主代理 700ms；断言连接永久关闭、挂起调用以传输类错误返回、同一已关闭 Transport 的下一次调用为 `unavailable`、资源归零；恢复后新建连接/Transport 调用成功。
- 多 endpoint failover：在同一 NATS 进程前额外创建两个 loopback 代理 A/B，客户端按 URL 顺序先连 A；只切断 A 后断言客户端重连到 B、新调用成功、挂起调用成功或干净失败，且主代理上的 mount 不受影响。该验证是同进程双 loopback endpoint，不等价于跨主机/多集群 failover。
- 重连风暴与 Transport churn：先 `Shutdown` replica mount 改变 queue-group 成员，再对主代理执行 6 轮 50ms cut / 60ms restore，期间并发混合 unary 与 server-stream 调用；恢复后等待全部连接重连、重新 `Mount` replica（新 generation），断言共享 Transport 与 mount 恢复、replicated service 重新由双方分担；随后用挂起 `Slow` 调用验证 `Transport.Close` 与 `Transport.Shutdown` 中止在途调用并归零资源，新建 Transport 恢复成功。
边界：`MaxReconnects` 耗尽后 `nats.Conn` 永久关闭，connectnats 不自动重建 Transport；core NATS 不重传，挂起请求不会重放（at-most-once），调用方需新建连接/Transport；风暴期间成功/失败调用条数随调度波动，属预期。该场景拒绝非空 `--faults`/`--frame-faults`，详见 [ADR-CL-026](docs/decisions.md)。

`burst` 是定向场景：固定执行 2 轮负载形状矩阵，每轮顺序覆盖零消息 server/client/bidi 流、unary 空/1 字节/1 MiB payload、server 512 条/client 256 条/bidi 128 条长流，然后并发执行小 unary、1 MiB unary、128 条 server-stream、64 条 client-stream、64 条 bidi 与 replicated service unary 的混合批次。所有调用必须成功并通过摘要、消息计数、响应 header/trailer 校验；每轮写入 `load/burst-check`，失败时合成 `MicroCheck` 使 strict/lenient 同时失败，最终仍检查 handler 退出与 `Live=0`。慢读/send-stall/队列溢出仍由 `credit-stall`、`slow-consumer`、`resource-limits` 覆盖，`burst` 不重复注入故障；混合并发负载可作为 #17 重叠故障调度的基础，但重叠故障计划器尚未实现。该场景拒绝非空 `--faults`/`--frame-faults`，详见 [ADR-CL-027](docs/decisions.md)。

`compound-faults` 是定向场景：固定 2 轮、每轮 3 个固定相对偏移的重叠 profile：`proxy-delay(0/700ms)+client-cancel(150ms/700ms)`、`proxy-flap(0/800ms)+service-shutdown(150ms/800ms)`、`proxy-bandwidth(0/800ms)+client-restart(200ms/800ms)`。每个 profile 并发运行两个 `runFault` 窗口和混合 unary/client-stream/server-stream/bidi worker；oracle 按调用与所有重叠窗口的允许码并集判定。`model.FaultWindow` 新增 `overlap_with`，`recordFault` 记录与已完成窗口的时间重叠，`runFault` 的 `fault-begin` 记录 `active_faults`，`events.jsonl` 增加 `fault-overlap`/`fault-overlaps` 事件；每个 profile 结束后等待 `--settle` 并断言恢复调用成功与重叠记录递增，失败合成 `MicroCheck` 使 strict/lenient 同时失败。该场景拒绝非空 `--faults`/`--frame-faults`；通用 `light`/`heavy` 的 `--faults` 顺序规划仍不重叠；`nats-kill + max-payload` 等竞争同一 NATS 进程重启权的组合尚未纳入，详见 [ADR-CL-028](docs/decisions.md)。

### 本地 Docker 三节点集群与外部集群目标

`deploy/docker/` 提供可销毁的本地 3 节点 NATS 集群（镜像固定 `nats:2.15.4`，宿主端口 `14222/14223/14224`，node-1 monitoring `18222`）：

```sh
docker compose -f deploy/docker/docker-compose.yml up -d
go run ./cmd/chaos run --scenario cluster-smoke --seed 1 \
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224
go run ./cmd/chaos run --scenario cluster-faults --seed 1 \
  --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224 \
  --cluster-containers chaoslab-nats-1,chaoslab-nats-2,chaoslab-nats-3
docker compose -f deploy/docker/docker-compose.yml down -v
```

`cluster-faults` 只操作一次性本地容器（固定 `container_name` 为 `chaoslab-nats-1/2/3`）：replica 节点 `docker kill`、`docker stop -t 2`、`SIGUSR2` lame-duck（`nats-2.conf` 配置 500ms grace / 30s duration；场景断言日志出现 `Entering lame duck mode`）后 primary 继续服务、重启后 replica 重新加入 queue group；primary 节点 `docker stop -t 2` 后 non-replicated 调用返回 `unavailable`、replicated 调用由 replica 接管，重启后路由与 micro discovery 恢复。每个 down/restart 区间记录为 `nats-kill`/`nats-stop` 故障窗口。`cluster-network-faults` 使用 `chaoslab-net-1/2/3`（`nicolaka/netshoot:v0.13` 共享 NATS 网络命名空间）执行 node-2 网络断开/恢复与全节点 `tc netem delay 80ms 10ms loss 2%`，断言 stale queue 调用干净失败不挂起、replica 零流量、恢复后重分布及 netem 延迟/清理恢复；故障窗口记录为 `route-partition` 与 `proxy-delay`（target `cluster:netem`）。`cluster-link-faults` 在同一批 sidecar 上执行 node-2 定向 netem/带宽限制，以及 `tc prio`（显式 `priomap 0`）+ `u32` 仅匹配 TCP 源/目的端口 6222 的 route-port 过滤：跨节点调用干净失败而 node-2 本机 4222 直连调用成功，移除过滤后跨节点恢复。reload、ACL/auth、TLS/leaf/gateway、soak 仍未接入，详见 [ADR-CL-031](docs/decisions.md)/[ADR-CL-032](docs/decisions.md)/[ADR-CL-033](docs/decisions.md)/[ADR-CL-041](docs/decisions.md)/[ADR-CL-063](docs/decisions.md)。

`cluster-smoke` 是外部集群 target 的只读骨架：不启动本地 `nats-server`、不创建 loopback 代理；client/monitor 连接全部 URL，primary mount 固定连第一个 URL、replica mount 固定连第二个 URL，验证四类 RPC 跨节点往返、replicated service 的 queue-group 在真实 route 上由两节点共同分担、`$SRV.PING/INFO/STATS` 与最终 STATS/metrics 对账。每轮/断言写入 `load/cluster-check`，失败合成 `MicroCheck`。该场景拒绝非空 `--faults`/`--frame-faults`，只用于非破坏性集群验证；共享 context（如 `sys.dev`/`veas.dev`）不作为破坏性目标。容器 stop/start、route 分区、netem、reload、lame-duck、ACL/auth、TLS、leaf/gateway、长时 soak 的集群故障后端尚未接入，详见 [ADR-CL-030](docs/decisions.md)。

尚未纳入当前实现、按计划后续补齐的故障源包括：ACL/auth 变化、TLS/leaf/gateway、跨机慢消费者尾延迟与 4h 以上 soak、通用随机负载的重叠故障规划器，以及未来通过独立拓扑适配层接入的线上 NATS 集群（仅非破坏性验证）。

## Oracle 双判定

同一次运行、同一份调用账本同时用 strict 和 lenient 两套规则判定；`summary.json` 与 `report.md` 分别列出两套 findings。

两套判定都检查的硬约束：

- 成功调用的消息数、发送数、payload/count/order 的 SHA-256 摘要、响应 metadata header 与 trailer 必须精确匹配；期望失败的 `Fail` 行为必须返回 `invalid_argument` 且 detail 为 `chaos-detail:<callID>`。
- 恢复探针和故障期外的正常调用必须成功；故障期外出现传输类错误视为 finding。
- 调用不能挂起（超过 `--call-timeout` 记为 `hang`），handler panic 不能逃逸到调用方（记为 `escaped-panic`）。
- 标记了 `expect_no_header`/`expect_no_trailer` 的定向调用在终态后不得让迟到响应 header/trailer 进入 `CallInfo`（`late-response-header-visible` / `late-response-trailer-visible`）。
- 每个 metrics side 必须满足 `Started - Ended == Live` 且最终 `Live == 0`（early 快照由 strict 检查，late 快照由 lenient 检查）；每个 `StreamStarted`/`StreamEnded` 必须配对，重复开始/无开始结束报 `stream-pairing`，并带 `side`/`procedure`/`stream_id`/`kind`。仍在活动的流按 side/procedure/stream_id/age 报告 `streams-not-drained`，默认观察窗口 `--drain-window` 5s；含连接丢失类故障时使用 `--connection-drain-window`（默认 10s）。服务端 handler 未退出报 `handler-not-exited`（带 call_id/procedure/stream_id/age）。
- 定向调用可用 `expect_cancel` 声明客户端应发布 cancel 且服务端流应以 `canceled` 结束（deadline 调用允许 `deadline_exceeded`）：代理未观察到 cancel 里程碑报 `cancel-not-published`，服务端终态码不符报 `cancel-not-consumed`。`opening-cancel`、`late-frame` 的 ready/headers cancel 类、`cancel-loss`、`restart-opening` 显式停止类已启用该断言。
- **连接丢失已知边界单列**：当服务端流/handler 在快照时仍存活，且其对应调用在重叠的连接丢失故障窗口（`proxy-cut`/`proxy-flap`/`nats-kill`/`nats-stop`/`max-payload`，含故障后 3s 宽限）内以 `unavailable`/`deadline_exceeded`/`data_loss` 结束时，该残留归入 `oracle.known_boundaries`（`connection-loss-stream` / `connection-loss-handler`）；同一窗口内客户端因 `ready` 丢失、后续帧被 nats.go 重连缓冲投递而得到的 `internal`（文案精确为 `frame msg before ready` 或 `frame headers before ready`）归为 `connection-loss-handshake-frame`，client-streaming 调用的单条响应 `msg` 丢失而成功 `end` 到达导致的 `unimplemented`（文案精确为 `unary stream has zero messages`）归为 `connection-loss-response-frame`，client-streaming 请求尾部帧丢失（服务端只收到前缀并成功应答，响应 digest 不一致）归为 `connection-loss-client-stream-tail`。这些记录写入 `summary.json` 的 `known_boundary_count` 并在 `report.md` 单列，不计入 strict/lenient 违规；显式 Transport 停止（`canceled`/协议错误/无对应调用的客户端流残留）仍报 `streams-not-drained` / `handler-not-exited`。客户端侧残留、故障窗口外的残留、其他 `internal` 错误以及其他 shape 的零消息错误也始终是真实失败。
- 最终 goroutine/fd/heap 相对基线不能无界增长：strict slack 为 goroutine 8、fd 8、heap 64 MiB；lenient slack 为 goroutine 32、fd 32、heap 256 MiB。最终快照前会释放 harness 自己持有的账本内存。

两套判定的差异：

- **strict**：错误码必须落在与该调用生命周期重叠的具体故障窗口所允许的集合内，且故障结束后的宽限期为 1s。
  - `proxy-delay` / `proxy-delay-c2s` / `proxy-delay-s2c` / `proxy-bandwidth`：`deadline_exceeded`、`unavailable`
  - `proxy-cut` / `proxy-flap` / `nats-kill` / `nats-stop`：`unavailable`、`deadline_exceeded`、`data_loss`
  - `max-payload`：`resource_exhausted`、`unavailable`、`deadline_exceeded`、`data_loss`
  - `service-shutdown`：`unavailable`、`deadline_exceeded`、`canceled`
  - `client-cancel`：`canceled`、`deadline_exceeded`
  - `client-restart` / `client-shutdown`：`canceled`、`unavailable`、`deadline_exceeded`
- **lenient**：只要调用与某个故障窗口重叠（含故障结束后 3s 宽限），就允许连接层明确的传输类错误码：`canceled`、`deadline_exceeded`、`unavailable`、`data_loss`、`resource_exhausted`、`aborted`；但仍禁止故障期外的错误、挂起、panic 逃逸、静默成功/数据损坏、资源泄漏和恢复失败。

micro 的 `$SRV.PING.<name>`、`$SRV.INFO.<name>`、`$SRV.STATS.<name>` 在初始阶段和最终阶段都会检查：type、name/version/description/metadata、endpoint 列表及其 subject/queue group；最终 STATS 还会和 server metrics 对账。micro 自身的 `$SRV.>` 请求不计入数据面 metrics。

## 产物

每次运行输出到 `--out` 目录：

- `report.md`：人读报告，包含判定、故障窗口、findings、复现命令。
- `summary.json`：机器可读汇总与两套 oracle findings。
- `calls.jsonl`：每次调用尝试的观测记录（阶段、方法、耗时、错误码、摘要、metadata、起止故障）。
- `faults.jsonl`：完成的故障窗口。
- `events.jsonl`：阶段、mount、NATS 连接/重连、故障、警告的时间线（带相对起始的 `offset_ms`）。
- `metrics-early.json`、`metrics-late.json`：探针后与最终阶段的 metrics 快照。
- `micro-checks.json`：PING/INFO/STATS 检查结果。
- `cancel-checks.json`：`expect_cancel` 调用的 cancel milestone 与服务端流结束观测（供 `recheck` 使用）。
- `resources.json`：基线/最终 goroutine、fd（Linux/WSL 可用）、heap 与代理计数。
- `goroutines.txt`、`heap.pprof`：结束时的 goroutine dump 与堆 profile。
- `nats-server.log`、`nats.conf`：外部 NATS 服务端日志与 harness 生成的配置。

`schema` 定义见 `internal/model/model.go`（当前 `SchemaVersion = "1.0"`）；`summary.json` 顶层与 `calls.jsonl` 每一行都带 `schema_version` 字段，用于兼容性识别。确定性重放自测（同 seed 拓扑/worker 计划/payload 字节一致、不同 seed 分叉）与 oracle fixture/资源阈值边界见 `internal/target/connectnats/replay_test.go`、`internal/oracle/fixtures_test.go` 与 `internal/artifact/store_test.go`。

## 已知 finding 与加固项

分类与准入规则见 [docs/findings/README.md](docs/findings/README.md)：`bug` 计入运行时缺陷，`hardening` 只是构造期校验加固，`known-boundary` 不重复登记；编号 `F-NNN` 仅用于追溯。当前 9 条中 7 条 `bug`（F-001/F-002/F-003/F-006/F-007/F-008/F-009，其中 F-006/F-007/F-008/F-009 为边界正确性）、2 条 `hardening`（F-004/F-005）。

- [F-001](docs/findings/F-001-opening-cancel-receive-drops-ready.md)（**bug，高**；**已修复**，`connectnats-go` `9bf54d3` / ADR-096）：opening 阶段取消时，阻塞中的 `Receive` 直接 cleanup 丢弃在途 `ready`，绕过 `protocol.md` §10.5 宽限期。最小复现位于 `repro/openingcancel/repro_test.go`，默认被 `go test ./...` 跳过；设置 `CHAOSLAB_REPRO=1` 后运行 `go test ./repro/openingcancel -v -count=1` 可作修复后回归检查。修复验证与重跑结果见 finding §6。
- [F-002](docs/findings/F-002-unary-cancel-before-registration.md)（**bug，高**；**已修复**，`connectnats-go` PR #16 / `e9c1c43` / ADR-099）：一元请求发出后立即取消时，取消广播可在服务端先于 `registerUnary` 命中而被当作未知 streamID 丢弃，handler 与并发槽在没有 deadline 时永久滞留到 `Shutdown`。最小复现位于 `repro/unarycancel/repro_test.go`，设置 `CHAOSLAB_REPRO=1` 后运行 `go test ./repro/unarycancel -v -count=1` 可作回归检查；修复前记录 100 次中 32 个 handler 滞留（finding §3）。
- [F-003](docs/findings/F-003-precanceled-frame-open-runs-handler.md)（**bug，中高**；**已修复**，`connectnats-go` PR #17 / `ef2b008` / ADR-100）：帧式调用在 context 已取消/已过期后首次 `Send` 仍可能因 `watchContext` 异步竞态发布 `open`，导致服务端 handler 已启动并产生副作用，调用方却收到 `Canceled`/`DeadlineExceeded`。最小复现位于 `repro/optionmatrix/repro_test.go` 的 `TestPrecanceledFrameCallDoesNotStartHandler`，设 `CHAOSLAB_REPRO=1` 后运行 `go test ./repro/optionmatrix -v -count=1` 可作回归检查。
- [F-004](docs/findings/F-004-identity-compressor-breaks-framed-calls.md)（**hardening，低**；**已修复**，`connectnats-go` PR #18 / `61f3f8f` / ADR-101）：`WithCompressors` 接受保留名 `identity` 的压缩器，默认 identity 编码因此实际压缩并带 `Connect-Compressed: 1`，帧式调用全部以 `Internal` 失败，而一元路径静默成功。最小复现位于 `repro/optionmatrix/repro_test.go` 的 `TestIdentityCompressorRejected`。
- [F-005](docs/findings/F-005-non-token-codec-name-breaks-calls.md)（**hardening，低**；**已修复**，`connectnats-go` PR #18 / `61f3f8f` / ADR-101）：`WithCodecs` 接受非 token（含 CR/LF/空串/空格/逗号）codec 名称；`nats.go` 将 CR/LF 清洗为空格后对端看到不同名称，所有调用返回 `Unimplemented`。最小复现位于 `repro/optionmatrix/repro_test.go` 的 `TestNonTokenCodecNameRejected`。
- [F-006](docs/findings/F-006-unary-deadline-late-response.md)（**bug（边界），中低**；**已修复**，`connectnats-go` PR #19 / `1a6ecf8` / ADR-102）：一元服务端在 `WithMaxCallDuration` 到期后没有 watcher 或 `Send` 过期检查，handler 迟到 `Send` 仍向客户端返回成功，handler 过期后返回 nil 则误报 `Unimplemented`。最小复现位于 `repro/optionmatrix/repro_test.go` 的 `TestUnaryMaxCallDurationRejectsLateSend`。
- [F-007](docs/findings/F-007-unary-error-response-header-lost.md)（**bug，中低**；**已修复**，`connectnats-go` PR #20 / `22c6d1c` / ADR-103）：一元 handler 在错误响应上设置的 `CallInfo.ResponseHeader` 已由服务端写入 `Connect-Res-*`，但客户端错误分支只解码 trailer，调用方读到空的 `ResponseHeader`；默认配置、文档化用法即可触发。最小复现位于 `repro/unaryerrormeta/repro_test.go` 的 `TestUnaryErrorResponseHeaderReachesClient`。
- [F-008](docs/findings/F-008-empty-payload-skips-codec.md)（**bug，中低**；**已修复**，`connectnats-go` PR #21 / `83ad0ba` / ADR-104）：服务端一元/帧式 `Receive` 对零长度请求 payload 跳过 `codec.UnmarshalRead`，`Connect-Codec: json` 加空正文的异常请求进入 handler 得到零值消息甚至成功响应，而不是 `InvalidArgument`；帧式空 `msg` 帧同样。最小复现位于 `repro/emptyjson/repro_test.go` 的 `TestEmptyJSONRequestIsRejected`。
- [F-009](docs/findings/F-009-unary-error-body-metadata-ignored.md)（**bug，中低**；**已修复**，`connectnats-go` PR #22 / `a921d0e` / ADR-105）：一元错误响应正文的 end-stream `metadata` trailer 被丢弃、正文解码错误被忽略；按 §7 在错误正文带 trailer 的对端调用方读到空 `ResponseTrailer`，非法 metadata 值被 header 状态掩盖而非 `InvalidArgument`。最小复现位于 `repro/unaryerrorbody/repro_test.go` 的 `TestUnaryErrorBodyMetadataReachesTrailer`。

### 资源限制相关已知边界（known-boundary，不计 finding）

以下行为已由 `repro/optionmatrix` 探针与/或 `resource-limits` 场景实跑确认，属于既有文档声明或既定契约取舍（详见 [ADR-CL-024](docs/decisions.md)），不重复登记为 finding：

- **一元错误响应正文绕过大小预算与压缩校验**：带 `Connect-Error-Code` 的响应正文不按 `WithReadMaxBytes`/`WithStreamMaxBytes` 限制，也不因 `Connect-Compressed` 解压错误正文；450 字节纯 JSON 错误正文在 32 字节预算下完整解析，gzip 标记错误正文返回 `internal: malformed end stream`（`connectnats-go/docs/protocol.md` §8；探针 `TestProbeUnaryErrorBodyBudgets`）。
- **`-Bin` 元数据值不做 base64 校验**：请求/响应 `Connect-Req-*`/`Connect-Res-*` 的 `-Bin` 值原样透传（请求 `X-Blob-Bin: %%%not-base64%%%` 与响应 `X-Blob-Bin: !!!not-base64!!!` 双向原样）；调用方需按 connect 约定用 `connect.EncodeBinaryHeader` 预编码（`protocol.md` §6.3；探针 `TestProbeMetadataMatrix`、场景 `metadata-passthrough`）。
- **帧式 trailer 不受 `WithHeaderMaxBytes` 限制**：300 字节头预算下 500 字节 end-stream trailer 仍正常解码（`connectnats-go/docs/design.md` §12.3；场景 `framed-trailer-unbounded`）。
- **`WithHeaderMaxBytes` 计入整帧全部 header**：包含 ready/协议头（ready 帧约 155–192 字节），预算过小（如 64/80）会先拒绝 ready；需预算 ≥300 才能覆盖握手并观察响应 metadata 超限（场景 `framed-response-header-budget`、`framed-response-metadata-budget`）。
- **open 内嵌首消息计入 `WithStreamMaxBytes`**：首条消息随 open 帧到达时同样受 stream budget 约束，超限在 handler 启动前以 `resource_exhausted: stream buffered ...` 拒绝（`server_dispatch.go`；场景 `open-embedded-over-budget`）。
- **构造期选项校验**：负值、`WithWindow(0)` 必须配 `WithStreamMaxBytes`、keepalive `timeout >= 2*interval` 等非法配置仅在构造期拒绝，归 `hardening`，不计入 bug 数；由 `repro/optionmatrix` 的 `TestProbeWindowAndReadBufferMatrix/option_validation` 覆盖。

### 连接丢失相关已知边界（known-boundary，不计 finding）

- **opening 握手后 `ready` 丢失**：客户端已发出 `open`、服务端已开始流并发布 `ready`，但 broker 重启/断链丢失 `ready` 时，客户端按 `protocol.md` §10.5 宽限期结束移除路由且不再发 cancel；服务端流保留到客户端声明的调用 deadline 或 keepalive 超时（`heavy` 默认 `call_timeout=30s`）。harness 的最终阶段会先排空残留流再拍 micro STATS 与 `metrics-late`（ADR-CL-043），`quiesce-timeout` 事件带活动流明细。
- **`max_payload` 降级下的 `Maximum Payload Violation`**：并发 1 MiB 负载时，降级 `max_payload` 后仍在飞/排队的超限帧会被 NATS server 以 `-ERR 'Maximum Payload Violation'` 断开；nats.go 对该 `-ERR` 永久关闭连接且不自动重连。`degradeMaxPayload` 在恢复 8 MiB 基线后重建被关闭的 client/mount/monitor 连接（mount 以新 generation 重新挂载），并记录 `load/connection-repair`；这不是 `connectnats` 的错误码问题。
- **`ready` 之后帧跨重连投递**：`ready` 丢失而后续 `msg`/`headers` 被 nats.go pending buffer 重连后投递时，客户端按 `protocol.md` §12.1 返回 `internal: frame msg before ready`（或 `frame headers before ready`）；oracle 仅在连接丢失故障窗口内将其归类为 `connection-loss-handshake-frame` known-boundary（ADR-CL-043）。
- **client-streaming 响应消息丢失**：client-streaming 的唯一响应 `msg` 在断链中丢失而带 trailer 的成功 `end` 帧到达时，客户端按 `protocol.md` §10.3 返回 `unimplemented: unary stream has zero messages`；oracle 仅在连接丢失故障窗口内将该精确文案且 `shape=client` 的调用归类为 `connection-loss-response-frame` known-boundary（ADR-CL-043）。
- **client-streaming 请求尾部丢失**：断链窗口内尾部 `msg` 帧丢失而 open 内嵌首条消息与 `close-send` 到达时，服务端看不到序号缺口并按已收到前缀成功应答；oracle 仅在连接丢失故障窗口内将 `shape=client` 且成功但 digest 不一致的调用归类为 `connection-loss-client-stream-tail` known-boundary（ADR-CL-056/062；at-most-once 边界，需要端到端保证请使用 JetStream/幂等键）。确定性代理丢帧回归位于 `repro/clientstreamtail/repro_test.go`，设 `CHAOSLAB_REPRO=1` 后运行 `go test ./repro/clientstreamtail -v -count=1`。

## 与 trustlab 的分工

`trustlab` 与 `chaoslab` 都会接触到集群、终止和协议边界，但职责不同：

- **`trustlab`**：发布证据与门禁框架。固定 claim → gate → mutation → 源码/脚本/日志锚点与可复现 manifest；默认规格覆盖单元/集成 `-race`、协议/安全/状态不变量等，nightly 已包含 3 节点集群（含 `max_subscriptions=64`、5000 跨节点调用与 512 在飞）、repeat、`fuzz`、构建 `repro` 与 `netem`（100ms 延迟、1% 丢包）。`trustlab repro` 指构建可复现，不是 bug 复现。
- **`chaoslab`**：运行期混沌发现工具。用真实 NATS 进程、代理/客户端故障、随机负载、帧级注入与双 oracle 找未知问题，产出 finding、调用账本、metrics、资源快照；`artifacts/` 不作为 release 证据，`repro/<finding>/` 是 bug 最小复现。
- **回流关系**：chaoslab 找到的问题应沉淀为 `connectnats-go` 确定性测试，并按需要补入 `trustlab` gate/mutation；trustlab 作为发布门禁和最终证据来源。
- **避免重复**：trustlab nightly 已覆盖的基线 3 节点集群/固定 netem 不要求在 chaoslab 重写；chaoslab 的集群/网络任务聚焦 trustlab 未覆盖的运行中故障注入（route 分区、断链、复合故障、帧级故障、长时 soak、真实跨主机 WAN/leaf/gateway），可复用 `trustlab/scripts/cluster-gate.sh` / `netem-inner.sh` 的拓扑与配置。
- **定向场景与单测**：`opening-cancel` / `late-frame` 等场景用于高密度随机/协议异常运行时验证，不替代 `connectnats-go` 的确定性单测与 trustlab 变异验证。

## 确定性

seed 固定以下内容：服务/方法/micro 身份拓扑、worker 分配与负载分布、payload 字节、代理抖动序列、故障顺序与相对时间槽。运行时的 goroutine 调度、网络到达顺序和真实耗时不是逐字节确定的；判断 finding 时请结合 `--seed` 与账本中的实际时间戳/故障窗口。

## 自测

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

单元测试覆盖：`rng` 确定性与同 seed 重放自测、代理延迟/断链/恢复、oracle strict/lenient 差异与 fixture 矩阵（重叠故障允许码并集、hang/panic/协议违规、资源阈值 8/32/64 MiB/256 MiB 校准）、配置解析与拓扑确定性、micro 配置 map 隔离、artifact schema 版本落盘与 `Close` 幂等。端到端运行需要本地 `nats-server` 二进制，未放进 `go test ./...`。

完整验证矩阵（本地/长时/集群/版本/受限资源）、实测数字与明确未验证边界见 [docs/verification.md](docs/verification.md)。

设计取舍与限制见 [`docs/decisions.md`](docs/decisions.md)。
