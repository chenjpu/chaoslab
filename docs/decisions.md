# ChaosLab 决策与限制记录

本文件记录 `chaoslab` 作为独立混沌测试工程的设计决策、首版范围与已知限制。编号格式沿用 `ADR-CL-<序号>`，只追加不修改历史条目。

## ADR-CL-001 独立仓库与本地 replace

**状态**：已采纳

`chaoslab` 是独立 Go module（`github.com/chenjpu/chaoslab`），通过 `go.mod` 中的 `replace github.com/chenjpu/connectnats => ../connectnats-go` 指向被测仓库，只在本地 `git init`，不创建远端。运行产物写入 `artifacts/`，`bin/` 与 `artifacts/` 均被 `.gitignore` 排除。

原因：混沌测试与故障注入不应改变被测仓库的测试门禁或发布流程；每次运行在 `summary.json` 记录被测仓库 `HEAD` 与实际使用的 `nats-server` 版本。被测仓库不修改线协议 v1、Go API 与选项默认值。

## ADR-CL-002 首版只覆盖本地单 NATS 进程

**状态**：已采纳（后续扩展）

首版在单机本地运行外部 `nats-server` 子进程，客户端与 mount 均通过 loopback TCP 故障代理连接。故障集合为：

- `proxy-delay`：代理层延迟 + seed 抖动
- `proxy-cut`：代理层断链与恢复
- `nats-kill`：强杀并重启 `nats-server`
- `nats-stop`：优雅停止并重启 `nats-server`
- `service-shutdown`：主 mount `Shutdown` 后重新 `Mount` 并重发 micro discovery

原因：先把可复现的运行框架、调用账本、双 oracle 与资源基线跑通，再扩展故障源。3 节点 route 集群、netem/netns、lame-duck、配置重载、ACL/auth、慢消费者、`max_payload` 降级、客户端故障、burst 场景与 leaf/gateway/跨主机 WAN 不在本轮范围内。WSL2 上具备 Docker、unshare -rn、ip、tc 等能力，后续可在不改变 runner/oracle 契约的前提下扩展 topology/fault 适配层。

## ADR-CL-003 Windows 上 nats-stop 回退到 Kill 且必须可观测

**状态**：已采纳

`nats-server -sl stop=<pid>` 在 Windows 本地环境返回 `Access is denied.`。`fault.NatsProcess.StopGraceful` 会记录失败原因并回退到 Kill，保证进程最终停止；`Runner` 将回退写入 `events.jsonl` 的 `nats-stop-fallback` 事件和 `summary.json` 的 warnings，并继续完成重启与重连等待。Linux/WSL 环境可直接验证优雅停止路径；Windows 上的 warning 属于已知平台差异，不是框架 finding。

## ADR-CL-004 heavy 场景提高 NATS 服务端 max_payload

**状态**：已采纳

heavy profile 包含 1 MiB 的 unary payload。NATS 默认 `max_payload` 为 1,048,576 字节，加上 protobuf/Connect/NATS 头后必然超限，因此 harness 在运行目录生成 `nats.conf`，以 `max_payload: 8388608` 启动基线 `nats-server`。后续的 `max_payload` 降级故障应显式重启为更低上限，而不是改变基线假设。

## ADR-CL-005 同一账本双 oracle：strict 与 lenient

**状态**：已采纳

每次运行对同一份 `calls.jsonl`、metrics、micro 检查与资源快照运行两套判定：

- strict 把错误码绑定到调用生命周期内重叠故障窗口的允许集合，故障结束宽限 1s；它用于发现契约精确性问题或较窄的失败模式。
- lenient 只要求在故障重叠（含结束后 3s 宽限）内错误属于文档允许的传输类错误码集合，故障期外仍严格要求成功；它用于筛出高置信度框架 bug。

两者都禁止：挂起、panic 逃逸、成功调用的内容/计数/顺序/metadata/trailer 不一致、恢复失败、metrics 生命周期不守恒、micro STATS 与 metrics 不一致、无界资源增长。

不把“client metrics 的 Ended 数等于账本行数”作为硬规则：在流创建前失败（例如 `resource_exhausted`）的合法调用不会触发 `StreamStarted`，该规则会误报；保留 per-side 生命周期守恒与 micro STATS 对账。

## ADR-CL-006 最终资源快照在释放 harness 账本后采样

**状态**：已采纳

最初最终 heap 快照会把 runner 自己保留的调用账本、故障窗口副本与 oracle 输入算作“增长”，heavy 短跑会因此误报 heap-growth。运行流程改为：先对账本执行调用/metrics/micro 判定，写出 micro 检查，释放 runner 与局部变量对账本/故障/检查切片的引用并 `runtime.GC()`，再采样最终资源并单独追加资源判定。这样快照衡量的是框架与运行时残留，而不是 harness 的观测数据。

## ADR-CL-007 首版资源上界与初始 nats-server 行为

**状态**：已采纳（待实测校准）

默认 `WithMaxConcurrentCalls` 对被测框架保持默认行为；harness 在 mount 时显式传入 `WithMaxConcurrentCalls(4096)`，避免普通负载下人为触发资源上限，把资源上限留给后续专门的故障注入。资源基线严格阈值（goroutine 8 / fd 8 / heap 64 MiB）与宽松阈值（32 / 32 / 256 MiB）如在实际运行中出现误报，应先用 pprof 与账本确认是真实泄漏还是采样/运行时缓存，再调整并记录。

## ADR-CL-008 时间与资源信息的可观测性

**状态**：已采纳

`events.jsonl` 记录相对运行开始的 `offset_ms`；`resources.json` 同时保存基线、最终、early/late metrics 与代理计数（accepts/cuts/rejected/bytes/active/dial_fails）；`calls.jsonl` 保存调用起止故障快照与耗时。故障窗口以 UTC 时间和 Unix 毫秒双份记录，供 oracle 与外部脚本使用。

## ADR-CL-009 第二批故障、故障窗口探针与允许码

**状态**：已采纳

在首版 5 个故障之后新增 6 个本地故障，`model.FaultSetAll` 与 light/heavy 默认集合扩展为 11 个：`proxy-bandwidth`（每方向 64 KiB/s 限速）、`proxy-flap`（140ms 断链 / 160ms 恢复循环）、`max-payload`（用 65536 字节上限重启 `nats-server`，窗口内同步发送 96 KiB 超限探针，结束后恢复 8 MiB 基线）、`client-cancel`（每次调用按 seed 交替 0–3ms cancel 或 deadline）、`client-restart`（新建连接/Transport/Client 原子替换后 `Close` 旧 Transport）、`client-shutdown`（同样替换后对旧 Transport 执行带 2s 超时的 `Shutdown`）。恢复阶段在所有普通探针后追加 96 KiB 大消息探针，验证基线 `max_payload` 已恢复。

每个故障窗口启动 `faultProbeLoop`，持续发送 unary/client-stream/server-stream/bidi 探针（`max-payload` 额外发送大消息），避免负载 worker 被慢调用或断连占满时窗口内没有新调用；teardown 通过 `probeWG` 等待探针退出。strict 按窗口把允许错误码绑定到具体故障：`proxy-delay`/`proxy-bandwidth` 允许 `deadline_exceeded`/`unavailable`；`proxy-cut`/`proxy-flap`/`nats-kill`/`nats-stop` 允许 `unavailable`/`deadline_exceeded`/`data_loss`；`max-payload` 允许 `resource_exhausted`/`unavailable`/`deadline_exceeded`/`data_loss`；`service-shutdown` 允许 `unavailable`/`deadline_exceeded`/`canceled`；`client-cancel` 允许 `canceled`/`deadline_exceeded`；`client-restart`/`client-shutdown` 允许 `canceled`/`unavailable`/`deadline_exceeded`。lenient 仍使用统一传输类错误码集合。

## ADR-CL-010 公开发布与隐私边界

**状态**：已采纳

`chaoslab` 公开托管在 `https://github.com/chenjpu/chaoslab`。ADR-CL-001 中“只在本地 `git init`，不创建远端”的本地开发阶段约束在公开发布后由本条目更新：`origin` 指向公开仓库，`main` 为默认分支；`bin/`、`artifacts/` 与本地运行产物继续由 `.gitignore` 排除，不进入公开历史。公开仓库只包含 harness 源码、测试、finding 报告、文档与设计决策；发布前检查工作区与历史中不包含本机绝对路径、用户名、凭据、令牌或内部地址，`go.mod` 中的 `replace` 保持指向同级 `../connectnats-go` 以维持独立仓库边界。

## ADR-CL-011 方向性延迟故障与代理按方向延迟

**状态**：已采纳

在本地代理上增加方向性延迟能力，用于命中 opening 握手等单向时间窗（`client -> server` 的 `open`/数据帧或 `server -> client` 的 `ready`/响应帧）。`fault.Proxy` 新增 `SetDirectionalLatency(clientToServer, serverToClient)`；`SetLatency(d)` 等价于双向 `d`，`ResetLink()` 同时清除两个方向；零延迟方向不附加 `SetJitter` 的抖动。代理在 `pipe` 中标记 `ClientToServer`/`ServerToClient` 方向。

新增故障 `proxy-delay-c2s` 与 `proxy-delay-s2c`（75ms 基准延迟 + 最多 50ms seeded 抖动，仅作用所选方向），加入 `model.FaultSetAll` 使默认 light/heavy 故障数由 11 增至 13；strict oracle 对两者沿用 `proxy-delay` 的允许错误码（`deadline_exceeded`、`unavailable`）。单测覆盖方向隔离与 `ResetLink`，配置测试覆盖故障目录，oracle 测试覆盖新故障码集合。该条为 ADR-CL-009 的增量扩展，不修改历史条目。

## ADR-CL-012 帧级故障代理 API

**状态**：已采纳

在代理上增加 NATS 协议帧级解析与故障规则，用于命中 opening `ready`、终态后 `headers`/`msg`/`end`、`credit`、`cancel` 等窄窗口，而不是只做连接级字节故障。`internal/fault/natsframe.go` 解析 `HPUB`/`HMSG` 的 `NATS/1.0` header block 提取 `Connect-Frame`，同时识别普通 `PUB`/`MSG` 与无 payload 的 NATS 控制命令；非 NATS 数据或无法识别的首部按原始字节透传（保留现有 echo 测试与代理透明性）。未完成帧会跨 `Read` 缓冲，完整后再应用规则。

`Proxy.SetFrameFaults([]FrameFault)` / `ClearFrameFaults` 提供五种动作：`FrameDelay`（延迟）、`FrameDrop`（丢弃）、`FrameDuplicate`（重复）、`FrameReorder`（持有当前匹配帧，直到同方向下一协议单元到达后先发后者再发当前帧）、`FramePartial`（按一半或 `ChunkSize` 拆分并间隔 `Delay` 发送）。规则支持 `Direction`（`ClientToServer`/`ServerToClient`/`DirectionBoth`）、`Frames` 列表（空匹配任意 `Connect-Frame`）、`Delay`、`ChunkSize`、`Count`（0 无限，>0 限制命中次数）；按规则顺序取第一条匹配并扣减次数。普通链路延迟/抖动/限速逻辑保留；规则本身暂未接入 `--faults` CLI，待 #7（过滤/里程碑）与 #8（定向场景）接入。

单测：`internal/fault/natsframe_test.go` 覆盖 `HPUB`/`HMSG` 帧提取、普通命令、半帧等待与透传；`internal/fault/frame_fault_test.go` 覆盖方向匹配、丢弃、计数重复、延迟、半帧拆分、重排与清除。真实 NATS no-fault 短跑（`light --seed 1 --duration 10s --workers 4 --services 5 --faults none`）验证代理解析不破坏正常协议流量（6,722 calls，strict/lenient PASS）。

## ADR-CL-013 帧级规则过滤与生命周期里程碑触发

**状态**：已采纳

ADR-CL-012 的帧级规则最初只能按方向和帧名全局匹配；为避免全局故障噪声掩盖目标调用，并让故障在确定的生命周期时点生效，增加按 procedure/method/stream 过滤、里程碑触发与 CLI 配置。

**决策**：

1. **协议元数据与流关联**：解析器从 `NATS/1.0` header block 提取 `Connect-Frame`、`Connect-Procedure`、`Connect-Stream`、`Connect-Request-Subject`，并记录 NATS `subject`/`reply`；每个代理连接共享 `connState`，从 `open` 的 `Connect-Stream`/`reply` respInbox、`ready` 的 respInbox 与 `Connect-Request-Subject` 映射、以及后续 respInbox/reqInbox 帧关联 stream token → procedure/method。无 header 消息或非 NATS 流量保持透传。
2. **过滤与里程碑**：`FrameFault` 增加 `Procedures`/`Methods`/`Streams` 精确过滤与 `ArmAt`。里程碑在 proxy 观测点定义：`open`（C2S）、`ready`（S2C）、`first-msg`（每 stream 首条 `msg` 帧）、`close-send`（C2S）、`end`（S2C）、`cancel`（C2S）。里程碑按 stream 记录且在匹配规则前更新，因此 `ArmAt` 规则在该 stream 看到指定里程碑后才可匹配（若目标帧也是里程碑帧，可在该帧生效）。`FrameFault.MatchesEvent` 复用同一过滤条件。
3. **Handler 与 Runner 集成**：`Proxy.SetMilestoneHandler` 提供回调；`Runner` 在配置了带 `ArmAt` 的规则时只把命中规则过滤条件的里程碑事件写入 `events.jsonl`（`kind=milestone`），避免正常 heavy 流量被海量日志淹没；安装规则时写入 `frame-faults` setup 事件。
4. **CLI/Config**：`model.Config.FrameFaults []string` 与 `--frame-faults` 接受分号分隔规则，每条规则为逗号分隔 `key=value`（`direction` 默认 `both`；支持 `action`、`frames`、`procedures`、`methods`、`streams`、`delay`、`chunk`、`count`、`arm_at`/`arm`）；`ResolveConfig` 校验规则，`internal/fault/config.go` 负责解析；规则随配置写入 `summary.json`。与现有 `--faults` 并存（帧级规则为独立全局规则，不占顺序故障窗口；需要按时间窗启停时由后续定向场景组合）。

**证据**：`internal/fault/config_test.go` 覆盖解析、列表、默认值与非法规则；`internal/fault/lifecycle_test.go` 覆盖 procedure/method/stream 过滤、`arm_at=ready` 与 `arm_at=first-msg` 触发、里程碑事件顺序与字段（open/ready/first-msg/close-send/cancel/end，且第二条 msg 不重复触发 first-msg）。真实 NATS 端到端短跑：
- `light --seed 1 --duration 10s --workers 4 --services 5 --faults none --frame-faults 'direction=s2c,action=delay,frames=ready,procedures=/svc01/Count,delay=10ms'`：5,562 calls，strict/lenient PASS；
- `light --seed 2 --duration 10s --workers 4 --services 5 --faults none --frame-faults 'direction=s2c,action=delay,frames=ready,procedures=/svc01/Count,delay=10ms,arm_at=open'`：7,888 calls，strict/lenient PASS，`events.jsonl` 记录 390 条仅命中 `/svc01/Count` 的 `open` 里程碑事件。

## ADR-CL-014 `opening-cancel` 定向场景

**状态**：已采纳

F-001/#13 这类 opening 窗口问题在随机 heavy 里命中率低；需要短时、可复现、逐变体断言的高密度定向场景，而不是继续加大随机负载。新增 scenario `opening-cancel`（level `opening-cancel`），默认 `duration=10s`、`workers=8`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`；该场景管理自己的注入，若用户同时传 `--faults`（非 none）或 `--frame-faults` 则在 `ResolveConfig` 报错，避免与场景内部规则冲突。

实现（`internal/target/connectnats/opening_cancel.go`）：
- setup 在 proxy 安装帧级规则：`FrameDelay`、`ServerToClient`、`Frames=ready`、`Delay=50ms`，使每个调用在终止时仍处于 opening；规则随 setup 写入 `events.jsonl` 的 `frame-faults` 事件。
- 8 种变体按 worker/call/seed 轮转：`receive-ctx-cancel`、`receive-close`、`receive-deadline`（server-stream `Count`，`CallServerStream` 后阻塞 `Receive`，5ms 后 cancel/Close 或 5ms 内层 deadline）、`send-ctx-cancel`、`send-close`、`send-deadline`（client-stream `Collect`，第一次 `Send` 发 open 后第二次 `Send` 阻塞，再 cancel/Close/deadline）、`transport-close`、`transport-shutdown`（为每次调用建立独立 NATS 连接/Transport/Client，`CallServerStream` 发 open 后在 ready 到达前执行 `Transport.Close` 或 2s 限时 `Shutdown`，复用同一 client metrics side）。
- 每个 call 记录 `ExpectedCode`（`canceled` 或 `deadline_exceeded`），由现有 oracle 校验：错误码不符/意外成功、服务端流未随 cancel 排空、metrics 生命周期/资源基线/发现对账均由 strict/lenient 捕获；call ID 编码变体与 worker/序号，失败可定位。
- 共享客户端连接上 50ms ready 延迟按 TCP 顺序串行化；worker 每次调用后节流 `2 × readyDelay × workers`（总吞吐约 10 calls/s），避免并发 opening 路由排队超过 §10.5 宽限期（首次未节流的实现出现过 80 条服务端流积压）。
- 执行流程 `executeOpeningCancel` 只跑初始/最终 micro discovery、早/晚 metrics 与定向 load，不跑通用 probe/recovery/post 调用；summary/report/reproduce 复用现有结构，`reproduceCommand` 与 report 会写出 `--frame-faults`。

**证据**：`profiles_test.go` 覆盖 opening-cancel 默认值与非空 `--faults`/`--frame-faults` 拒绝；实跑（Go 1.27.5）：
- `opening-cancel --seed 1 --duration 5s --workers 4 --services 5`：50 calls，8 种变体各 4–8 次，strict/lenient PASS，客户端/服务端 metrics live=0；
- `opening-cancel --seed 1 --duration 10s --workers 8 --services 5`（默认）：104 calls，strict/lenient PASS；
- `go run -race opening-cancel --seed 2 --duration 5s --workers 4 --services 5`：49 calls，strict/lenient PASS，无 data race。

## ADR-CL-015 `late-frame` 定向场景

**状态**：已采纳

#9 需要稳定覆盖「本地终态后的迟到 `ready` / `headers` / `msg` / `end` 不影响调用结果与 `CallInfo`，且 `-race` 无竞争」。随机 heavy 只在取消与帧到达恰好交错时偶发命中；新增 scenario `late-frame`（level `late-frame`），默认 `duration=10s`、`workers=5`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`。

设计：
- setup 按 procedure 安装帧延迟规则（`server -> client`、50ms）：`/svc01/Count` 与 `/svc02/Count` 延迟 `ready`，`/svc03/Count` 延迟 `headers`，`/svc04/Count` 延迟 `msg`，`/svc05/Count` 延迟 `end`；每次运行用 5 个服务的 `Count` 方法，互不干扰。
- `handlers.go` 的 server-stream `Count` 在首条响应前显式调用 `stream.SendHeaders()`，使 `headers` 成为独立帧。此前 headers 随首个 `msg` 帧 piggyback，延迟 `headers` 规则无法命中，且 msg/end 变体因单次 `Receive` 提前返回而误报 expected-error-but-succeeded；该实现已在 #9 中修正。
- 5 种变体循环：`late-ready-cancel`（svc01，cancel）、`late-ready-close`（svc02，`Close()`）、`late-headers-cancel`（svc03）、`late-msg-cancel`（svc04，2 条消息）、`late-end-cancel`（svc05，2 条消息）；均以 `LoopReceive` 持续 `Receive` 到错误，5ms 后 cancel/Close，使目标帧在终态后到达；期望码均为 `canceled`。
- worker 每次调用后节流 `2 × 50ms × workers`（约 10 calls/s），避免延迟帧在共享连接上排队超出 grace。
- `model.CallRecord`/`callPlan` 增加 `ExpectNoHeader`、`ExpectNoTrailer`；oracle 在 strict 与 lenient 都检查 `late-response-header-visible` 与 `late-response-trailer-visible`。各变体按需设置标记：ready/headers 变体要求 header/trailer 都不可见，msg/end 变体要求 trailer 不可见（其 header 可能在取消前已由正常 headers 帧到达）。
- `executeLateFrame` 与 `opening-cancel` 类似：只跑初始/最终 micro discovery、早/晚 metrics 与定向 load；call ID 含变体与 worker/序号；`report.md`/reproduce 复用现有结构。

**证据**：`profiles_test.go` 覆盖 late-frame 默认值与拒绝额外故障；`oracle_test.go` 的 `TestLateMetadataExpectationViolations` 覆盖两条迟到元数据违规；实跑（Go 1.27.5）：
- `late-frame --seed 1 --duration 5s --workers 5 --services 5`：50 calls，5 变体各 10 次，strict/lenient PASS，metrics live=0；
- `late-frame --seed 1 --duration 10s --workers 5`（默认）：100 calls，strict/lenient PASS；
- `go run -race late-frame --seed 2 --duration 5s --workers 3 --services 5`：51 calls，strict/lenient PASS，无 data race。

## ADR-CL-016 与 trustlab 的职责边界

**状态**：已采纳

`trustlab` 与 `chaoslab` 在集群、终止、协议边界上存在场景重叠，但定位不同：trustlab 是可复现验证/证据框架（claim → gate → mutation → 源码/脚本/日志锚点 → manifest/score），默认规格连接 `connectnats-go` 的确定性测试，nightly 已覆盖 3 节点集群（`max_subscriptions=64`、5000 跨节点调用、512 在飞）、repeat、fuzz、构建 repro 与 netem（100ms/1% 丢包）。chaoslab 是运行期混沌发现工具：真实 NATS 进程、代理/客户端故障、随机负载、帧级注入、双 oracle 与 finding 产物。

边界决策：
1. **trustlab 继续作为发布门禁与最终证据来源**；chaoslab 的 `artifacts/` 只用于发现、复现与回归，不替代 trustlab manifest/锚点。
2. **chaoslab 发现的问题回流**：沉淀为 `connectnats-go` 确定性单测/集成测试，并按需加入 trustlab gate/mutation；定向 chaos 场景用于高密度运行时覆盖，不替代确定性与变异验证。
3. **集群/网络任务避免重写基线**：trustlab nightly 已覆盖的固定 3 节点集群/ netem 由 trustlab 负责；chaoslab #15/#24 聚焦运行中故障注入（route 分区/断链、复合故障、帧级故障、长时 soak、真实跨主机 WAN/leaf/gateway），可复用 trustlab 的 `cluster-gate.sh`/`netem-inner.sh` 配置，不重复造基础拓扑。
4. **命名区分**：trustlab `repro` gate 是构建可复现性（不同路径两次构建 hash 一致）；chaoslab `repro/<finding>/` 是 bug 最小复现。

本决策不改变两个仓库的代码、门禁或历史证据，只明确后续测试任务归属，避免重复建设。

## ADR-CL-017 `credit-stall` 与 `slow-consumer` 定向场景

**状态**：已采纳

#10 需要短时稳定命中 credit 丢弃/延迟与慢消费者单流/池级 `DataLoss`，并区分两者的爆炸半径。新增 scenario `credit-stall` 与 `slow-consumer`（level 同名），默认 `duration=8s`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`。实现位于 `internal/target/connectnats/credit_stall.go` 与 `slow_consumer.go`，共享的 `executeFlowScenario`/`withDedicatedClient` 位于 `flow_common.go`；复用初始/最终 micro discovery、早/晚 metrics、资源快照与 oracle；`run`/`list` 帮助同步更新。

`credit-stall`（4 workers）：
- 帧级规则：`client -> server` 的 `credit` 帧对 `/svc01/Count`、`/svc02/Count`、`/svc01/Echo` 丢弃；对 `/svc03/Count` 延迟 100ms。
- 4 个变体轮转：`credit-drop-timeout`（server-stream 100 条、默认窗口 16，收到 16 条后超时，期望 `deadline_exceeded`）；`credit-ping-progress`（独立客户端 `WithKeepalive(80ms, 2s)`，独立 credit 帧被丢弃后由 ping 携带累计 consumed 恢复，32 条完成）；`credit-delay-progress`（100ms 延迟后 credit 到达，32 条完成）；`bidi-credit-drop`（独立客户端 `WithWindow(16)`，先批量发送 32 条请求再接收响应，响应侧 credit 以独立帧发出并被丢弃，服务端 16 条后阻塞，期望 `deadline_exceeded`）。批量发送避免 credit 随下一条请求 `msg` 帧 piggyback，确保规则命中的是独立 credit 帧。
- 观测：`calls.jsonl` 记录各变体 `received_messages`/`outcome`/`error_code`；`credit-ping-progress` 在独立 credit 被丢弃下仍完成，只能经 ping 携带累计 credit 路径；`credit-delay-progress` 耗时体现 100ms 延迟；oracle 对成功调用校验完整消息数/摘要/metadata。

`slow-consumer`（2 workers）：
- 调度放大：`executeSlowConsumer` 在场景期间设置 `runtime.GOMAXPROCS(1)` 并在返回时恢复，写入 `setup/scheduler` 事件。这是对 GC 暂停/繁忙进程下调度窗口的确定性化：单 P 下 NATS 读协程可一次把共享池 channel（256 槽）填满，demux 也可一次把单流队列（1+8 槽）填满，从而稳定命中两条 `DataLoss` 路径。
- 帧级规则：`server -> client` 的 `ready` 对 `/svc04/Count`、`/svc05/Count` 延迟 100ms，让两 worker 的定向调用在短时内对齐并给 sibling 建立时间。
- 两个变体均用独立 NATS 连接/Transport：`WithWindow(0)`、`WithStreamMaxBytes(64 MiB)`、`WithReadBuffer(1)`（单流队列 `readBuffer+controlSlack=9` 槽，共享响应池最小 256 槽）。
  - `stream-queue-overflow`：`/svc04/Count` 发送 200 条消息（小于池容量 256，因此池不可能溢出），单流队列溢出 → `data_loss` + `response queue overflowed: ...`；同时在同一 Transport 上用独立 `connect.NewClientContext` 并发调用 `/svc01/Count` 4 条作为控制流，必须成功（`events.jsonl` 的 `flow-check` 记录 `control=ok`）。
  - `pool-drop-isolation`：`/svc05/Count` 发送 3000 条消息（大于池容量 256），共享池 channel 溢出触发 `runPool` 的 `abortStreams` → `data_loss` + `response inbox pool dropped N messages`。调用前先在同一 Transport 建立 idle sibling bidi 流（`/svc05/Echo`，发 1 条收 1 条后阻塞在 `Receive`），它必须在池丢弃时被同一错误中止；静默 250ms 让残余帧排空后，同一 Transport 上新的 `/svc01/Count` 4 条调用必须成功（池不关闭、新调用可继续）；worker 随后在主客户端的控制调用验证其他 Transport 不受影响。`flow-check` 事件记录 sibling/recovery 校验结果。
- 区分产物：单流溢出为 `response queue overflowed`（仅目标流失败、并发控制流成功）；池丢弃为 `response inbox pool dropped N messages`（同 Transport 的 sibling 一并失败、新调用可恢复、其他 Transport 不受影响）；`events.jsonl` 另记录独立客户端 `nats.ErrorHandler` 上报的 `load/nats-error`（NATS `slow consumer, messages dropped`）。未把这项内部校验写入 `ProtocolNote`，避免被现有 oracle 当作协议违规。
- `model.CallRecord` 增加 `ExpectedErrorContains`（`json:"expected_error_contains,omitempty"`），oracle 在期望错误码匹配后校验 `ErrorMessage` 包含该子串（新增 `error-message-mismatch`，strict/lenient 同报）。

**证据**（Go 1.27.5，Windows；`bin/nats-server.exe` v2.15.4）：
- `gofmt -l .` 无输出；`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过。
- `credit-stall --seed 1`（默认 8s/4 workers/5 services）：78 calls，4 变体 20/19/19/20，strict/lenient PASS；`--seed 2`：78 calls PASS。
- `slow-consumer --seed 1`（默认 8s/2 workers/5 services）：101 calls，stream-queue-overflow 33 次均 `response queue overflowed`、pool-drop-isolation 34 次均 `response inbox pool dropped`、control 34 次均成功，strict/lenient PASS；`--seed 2`：101 calls PASS。
- `go run -race ./cmd/chaos run --scenario credit-stall --seed 1 --duration 6s --workers 4 --services 5`：58 calls PASS；`go run -race ... slow-consumer --seed 1 --duration 6s --workers 2 --services 5`：68 calls PASS，无 data race。

## ADR-CL-018 `restart-opening` 与 `cancel-loss` 定向场景

**状态**：已采纳

#11 需要短时稳定命中 opening 阶段 Transport/连接停止与 cancel 帧丢失/延迟，并明确区分显式停止 Transport 与真实连接丢失的边界。新增 scenario `restart-opening` 与 `cancel-loss`（level 同名）：`restart-opening` 默认 `duration=10s`、`workers=4`、`services=5`，`cancel-loss` 默认 `duration=8s`、`workers=4`、`services=5`，两者 `call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`。实现位于 `internal/target/connectnats/restart_opening.go` 与 `cancel_loss.go`；`flow_common.go` 增加按场景选择的对称 keepalive 选项与独立连接/Transport 辅助函数，`runner.go` 在 setup 中只为这两个场景给共享客户端 Transport 与 `Mount` 追加 keepalive，并写入 `setup/keepalive`；其他场景继续使用默认 30s/90s。两个场景复用 `executeFlowScenario` 的初始/最终 micro discovery、早/晚 metrics、资源快照与 oracle，以及 `summary.json`/`report.md`/reproduce 结构。

`restart-opening`（200ms interval / 600ms timeout，宽限期 `min(interval,5s)=200ms`）：
- 帧级规则：`server -> client` 的 `ready` 延迟 80ms，使停止/断开动作落在 opening 握手内，并在宽限期结束前有迟到 ready 可达；每次调用使用独立 NATS 连接、Transport 与 Client，避免不同变体互相干扰。
- 6 个变体按 worker/call/seed 轮转：
  - `transport-close-ready` / `transport-shutdown-ready`：分别执行显式 `Transport.Close` 与 2s 限时 `Shutdown`；流在宽限期内收到迟到 ready 后发布 cancel，`Receive` 返回 `canceled` + `transport is closed`，服务端以 `canceled` 结束。
  - `transport-shutdown-expired`：25ms 限时 `Shutdown` 在宽限期结束前返回 `context.DeadlineExceeded`，但后台宽限期继续保留响应路由并在 ready 到达时 cancel/清理；`Receive` 仍返回 `canceled` + `transport is closed`；`flow-check` 记录到期命中。
  - `replace-transport`：opening 期间先创建替换连接中的新连接/Transport/Client，再对旧 Transport 执行 `Close` 并关闭旧连接；旧调用以 `canceled` + `transport is closed` 结束，新 Transport 上的 `/svc01/Count` 4 条控制调用必须成功（`flow-check`）。
  - `close-flush-reset`：`Transport.Close` 返回后立即关闭底层 NATS 连接；Close 已等待宽限期排空并 flush cancel，`flow-check` 记录 close 耗时，服务端应通过 cancel 而非 keepalive 超时结束。
  - `conn-reset`：真实连接丢失——opening 中直接关闭底层 `*nats.Conn`（不调用 `Transport.Close`）；响应池随订阅关闭触发 `abortAll`，流立即 abort 且不进入宽限期，`Receive` 返回 `unavailable` + `NATS connection closed`，同一 Transport 新调用被拒绝为 `unavailable`（`flow-check` 校验）；服务端 handler 只能等 600ms keepalive 超时后以 `canceled` 释放，且不发送 end 帧。

`cancel-loss`（100ms interval / 400ms timeout，keepalive timeout 400ms）：
- 帧级规则：`client -> server` 的 `cancel` 帧对 `/svc01/Count`、`/svc04/Count`、`/svc03/Echo` 丢弃；对 `/svc02/Count` 延迟 800ms（晚于 400ms keepalive 超时）。
- 4 个变体按 worker/call/seed 轮转：`cancel-drop-server`（server-stream 100 条，收到首条响应后 `Close` 发 cancel，被丢弃）、`cancel-delay-server`（同上，cancel 延迟 800ms；使用独立客户端连接，避免延迟帧阻塞共享连接的 c2s 管道）、`cancel-drop-bidi`（bidi 发 1 条收 1 条回显后 `Close`，cancel 被丢弃）、`cancel-drop-release`（server-stream cancel 被丢弃后立即用同一共享 Transport 和独立 `connect.NewClientContext` 调 `/svc05/Count` 4 条控制调用，必须成功，`flow-check` 记录）。
- 客户端在 `Close` 后再次 `Receive` 立即得到 `canceled` + `context canceled`，本地流资源同步释放；服务端 handler 阻塞在 credit 或下一次 `Receive`，因未收到 cancel 而在 400ms keepalive 超时后以 `canceled` 结束、移除路由且不发 end 帧，延迟到达的 cancel 被静默丢弃。`calls.jsonl` 校验期望错误码与消息，oracle 校验两侧 metrics `Started-Ended=Live`、最终 `Live=0`、micro STATS 对账与资源基线；未把场景内部校验写入 `ProtocolNote`。

**边界区分**：显式 `Transport.Close`/`Shutdown` 保留 protocol.md §10.5 宽限期（ADR-098），允许结果为 `canceled` + `transport is closed`，并在返回前 flush cancel；真实连接丢失（`conn-reset`）走 `abortAll` 立即中止，允许结果为 `unavailable` + `NATS connection closed`，服务端释放依赖 keepalive 超时。定向调用用 `ExpectedCode`/`ExpectedErrorContains` 精确锁定这两类结果，服务端 keepalive 的 `canceled` 沿用 oracle/micro 既有忽略集合，不增加未分类噪声；本决策不提前实现 #12/#13 的全量连接丢失分类或细粒度排空断言。

**证据**（Go 1.27.5，Windows；`bin/nats-server.exe` v2.15.4）：
- 改动的 Go 文件 `gofmt -l` 无输出（Windows 工作区未改动的 CRLF 文件会被 `gofmt -l .` 列出）；`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过。
- `restart-opening --seed 1`（默认 10s/4 workers/5 services）：100 calls，6 变体 16–17 次，strict/lenient PASS，最终 metrics `Live=0`；`--seed 2`：101 calls PASS。
- `cancel-loss --seed 1`（默认 8s/4 workers/5 services）：80 calls，4 变体各 20 次，均 `canceled` + `context canceled`，strict/lenient PASS，最终 metrics `Live=0`；`--seed 2`：80 calls PASS。
- `go run -race ./cmd/chaos run --scenario restart-opening --seed 1 --duration 5s --workers 2 --services 5`：42 calls PASS；`go run -race ... cancel-loss --seed 1 --duration 5s --workers 2 --services 5`：26 calls PASS，无 data race。

## ADR-CL-019 逐流排空、handler 退出与 cancel 交付断言（#13）

**状态**：已采纳

#13 需要在保持 strict/lenient 双口径的同时，把 `StreamStarted`/`StreamEnded` 配对、逐流排空、handler/ctx 退出与 cancel 发布/消费从聚合计数提升为可定位到 side/procedure/stream 的断言，并为连接丢失与非连接故障提供不同观察窗口。实现分布在 `internal/target/connectnats/metrics.go`、`handler_lifecycle.go`、`call.go`、`runner.go`、`run.go`、`internal/fault/proxy.go`、`internal/model/model.go` 与 `internal/oracle/oracle.go`。

设计：
- **逐流生命周期记录**：`MetricsRecorder` 为活动流保存 `side/procedure/stream_id/server/started_at/ready`，`MetricsSnapshot` 新增 `live_streams` 与结构化 `stream_issues`（`empty-stream-id`、`duplicate-start`、`duplicate-stream-id`、`end-without-start`）；`StreamEnded` 同时记录服务端终态码表供定向 cancel 断言查询。快照只携带活动流，结束后不保留全部历史，避免给最终堆基线增加常驻体积。
- **排空窗口**：`model.Config` 增加 `DrainWindow`（默认 5s）与 `ConnectionDrainWindow`（默认 10s），CLI 增加 `--drain-window` / `--connection-drain-window`；`Runner.drainWindow()` 在本次运行存在 `proxy-cut`/`proxy-flap`/`nats-kill`/`nats-stop`/`max-payload` 时选择连接丢失窗口，否则选择普通窗口。load 后、最终快照前及定向场景的 `waitQuiescent` 使用该窗口（无活动流时仍按原 150ms 静默提前返回）。oracle 对活动流逐条比较 `age_ms` 与所选窗口，超过期限的流以 `streams-not-drained` 给出 `side`/`procedure`/`stream_id`/`age_ms`/`window_ms`/`ready`/`server`；无结构化活动流明细的旧 fixture 保留原聚合计数回退。
- **handler/ctx 退出**：`buildServer` 用 `observeHandler` 包装每个方法 handler；通过 `CallInfo` 读取 `X-Chaos-Call` 与 `ServerInfo.StreamID`，记录启动总数、退出总数与当前活动 handler（含开始时间、call ID、procedure、stream ID）。`Run` 在 teardown 的 `Shutdown` 前抓取快照，避免 teardown 主动取消掩盖泄漏；oracle 对每个仍活动的 handler 报 `handler-not-exited`（strict/lenient 同报，字段含 `side=server`/`call_id`/`procedure`/`stream_id`/`age_ms`）。
- **cancel 发布/消费**：`Proxy` 永久记录每个 stream token 首次观测到的生命周期里程碑（`open`/`ready`/`first-msg`/`close-send`/`end`/`cancel`），`Milestone`/`HasMilestone` 供 oracle 输入使用；`CallRecord` 记录 `stream_id` 与 `expect_cancel`。`CallRecord` 的 `StreamID` 从客户端 `CallInfo.TransportInfo.(*connectnats.ClientInfo)` 提取；`Runner` 对 `expect_cancel` 调用构造 `CancelCheck`（代理是否观察到 c2s cancel 里程碑、服务端 metrics 终态码）。oracle 在代理未观察到 cancel 时报 `cancel-not-published`，服务端流终态不是 `canceled`（deadline 调用的 `deadline_exceeded` 也接受）时报 `cancel-not-consumed`。`opening-cancel` 全部变体、`late-frame` 的 ready/headers 变体、`cancel-loss` 全部变体与 `restart-opening` 的显式停止变体启用 `ExpectCancel`；`conn-reset` 与 Count(2) 的 late msg/end 变体因合法结果为 keepalive/正常结束而保持不标记。
- **兼容性**：`summary.json` 仅新增可选字段（`config.drain_window`、`config.connection_drain_window`、`handlers`、`metrics.*.live_streams`、`metrics.*.stream_issues`、`call.stream_id`、`call.expect_cancel`）；既有 oracle 规则名与 strict/lenient 语义不变，新增规则 `stream-pairing`、`handler-not-exited`、`cancel-not-published`、`cancel-not-consumed`。

**证据**（Go 1.27.5，Windows）：
- 新增/扩展单测：`internal/oracle/oracle_test.go` 的 `TestPerStreamDrainViolationIdentifiesStream`（逐流定位、普通/连接窗口边界）、`TestStreamPairingHandlerAndCancelFixtures`（配对、handler、cancel 发布/消费与 deadline 允许码）、`internal/target/connectnats/metrics_test.go` 的 `TestMetricsRecorderPerStreamLifecycle` 与 `TestHandlerTrackerReportsActiveHandlers`、`profiles_test.go` 的 drain 默认值与过短窗口拒绝。`go test -count=1 ./...`、`go vet ./...` 通过。
- 定向场景短跑（`--seed 1 --duration 5s --services 5`）：`opening-cancel`（4 workers）strict/lenient PASS；`late-frame`（3 workers）PASS；`cancel-loss`（2 workers）PASS；`restart-opening`（2 workers）PASS。首次 `opening-cancel` 实跑发现 deadline 变体的服务端终态合法为 `deadline_exceeded`，已把该码纳入 `cancel-not-consumed` 的 deadline 允许集合后复跑通过。

## ADR-CL-020 `callback-panic` 用户 hook panic 与可观测性边界场景（#19）

**状态**：已采纳

#19 需要覆盖 Codec/Compressor、Metrics 回调、logger handler、client interceptor 与 handler 的用户 hook panic，验证 panic 不逃逸到进程层、错误口径固定、资源与指标配对归零，并明确可恢复与契约内重抛边界。新增 scenario `callback-panic`（level 同名），默认 `duration=10s`、`workers=2`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`；实现位于 `internal/target/connectnats/callback_panic.go`，复用 `executeFlowScenario` 的初始/最终 micro discovery、早/晚 metrics、资源快照与 oracle，并接入 `run`/`list` 帮助。

设计：
- **隔离挂载**：每次调用为 variant 建立独立的 NATS 服务端/客户端连接、`Mount` 与 `Transport`，服务子树含调用 ID（`callbackpanic.wNNcNNNNN/vNN`），避免并发调用共享 queue group 或 wildcard 把请求投到只注册了其他 variant 方法的挂载点。`callPlan` 增加 `MethodOverride`/`ServiceOverride`，使 ledger 记录真实 procedure 与 service。
- **24 个 variant**：4 类 RPC 形状的 server handler panic + server interceptor panic；server/client codec `MarshalWrite`/`UnmarshalRead` panic；server/client compressor `Compress`/`Decompress` panic（`WithCompressors` 包装 `gzip`，必要时 `WithCompressMinBytes(0)` 与 `WithSendCompression("gzip")` 迫使路径命中）；server/client Metrics 的 `StreamStarted`/`StreamReady`/`StreamEnded`/`CreditBlocked` 回调 panic；server/client logger handler panic（服务端由 handler panic 触发 `logPanic`，客户端由 `StreamEnded` 回调 panic 触发 `logCallbackPanic`）。
- **可恢复 vs 契约内重抛**：服务端 handler/codec/compressor/interceptor panic 经 `callServer` 恢复为固定 `Internal` + `panic in server`，客户端错误不得包含 `SECRET-PANIC-VALUE-<variant>` 哨兵；运行期 Metrics 回调与 `slog.Handler` panic 在库回调边界被隔离，调用继续成功；客户端 codec/compressor panic、客户端构造期 `StreamStarted` panic 与 client interceptor panic 按既有契约在清理后原样重抛给调用方，场景在调用边界 recover 并断言 panic 值精确等于哨兵，然后用合成的 `Internal` + `expected client hook panic` 记账以让 oracle 验证错误码/消息。客户端 panic 后关闭 panic 开关，在同一 `Transport` 上再做一次后续调用，验证路由、并发名额与指标已经释放且传输仍可用。
- **配对与归零**：每个 variant 用 `connectnats.NewStreamTracker` 包装服务端/客户端 Metrics（基础回调仍写入 `r.metrics` 的 `server:callback`/`client:callback` side），调用后等待双方 `Live==0` 且 `Started==Ended`；服务端 handler 继续被 `observeHandler` 追踪，由 `handler-not-exited` 断言退出；Metrics 回调 panic variant 还要求被注入回调至少命中一次（`CreditBlocked` 用客户端窗口 1 + 服务端慢启动读 handler 或服务端窗口 1 的流式发送稳定触发）。`events.jsonl` 新增 `load/callback-check` 事件记录 variant、错误、回调次数与 tracker 计数。
- **日志边界说明**：服务端 handler panic 的 panic 值与栈按既有设计写入本地 logger（有长度上限、不发送给对端）；peer 可见错误只含固定 `panic in server`；回调 panic 日志记录回调名/panic 值/栈并由 `logWarn`/`logError` 隔离 logger handler 自身 panic。场景用哨兵断言 peer 错误和合成错误均不泄漏；不改变线协议、Go API 或选项默认值。

**证据**（Go 1.27.5，Windows；`bin/nats-server.exe` v2.15.4）：
- 新增 `callback-panic` 默认 profile/拒绝测试（`profiles_test.go`）；`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过。
- `callback-panic --seed 1`（默认 10s/2 workers/5 services）：354 calls，24 个 variant 均命中（每个约 6–8 次），strict/lenient PASS；`--seed 2`：354 calls PASS；最终 metrics `Live=0`，`handlers` started=exited、active=0。
- 短跑 `--seed 1 --duration 5s --workers 2 --services 5`：180 calls 全部 24 variant 命中，strict/lenient PASS；`go run -race` 同参数 170 calls PASS，无 data race。
- 开发期首轮实跑暴露两个 harness 问题并修正：并发挂载共用服务子树/queue group 时请求可能落到只注册了别的 variant 方法的 Mount 导致 `Unimplemented`（改为每次调用唯一服务子树）；`StreamTracker.Live` 在回调执行前减计数导致 `client-logger-panic` 偶发误报回调未命中（改为等待回调计数后再断言）。

## ADR-CL-021 连接丢失已知边界与真实流泄漏分类（#12）

**状态**：已采纳

#12 要求把连接丢失窗口导致的服务端 keepalive 滞留从真实流/handler 泄漏中分离，不能简单放宽 `streams-not-drained`。在 #13 的逐流 `live_streams`、handler 快照与 `CallRecord.StreamID` 基础上，`internal/oracle/oracle.go` 新增 `boundaryClassifier`，`model.OracleReport` 新增 `KnownBoundaries`/`BoundaryRecord`，`model.Summary` 新增 `known_boundary_count`，`internal/engine/report.go` 新增独立的 “Known connection-loss boundaries” 章节，CLI 摘要输出 `known-boundaries=<n>`。

分类规则（三条件同时满足，缺一即真实违规）：
1. 残留必须是服务端对象（`LiveStream.Server` 或活动 server handler）；
2. 必须能通过 `StreamID`（或 handler 的 `CallID`/`StreamID`）关联到调用账本中的一条调用，且该调用 `outcome=error`、终态码属于连接丢失类 `{unavailable, deadline_exceeded, data_loss}`——显式 Transport 停止/协议错误的 `canceled`/`internal` 等不在此列；
3. 该调用与至少一个连接丢失类故障窗口重叠（`proxy-cut`/`proxy-flap`/`nats-kill`/`nats-stop`/`max-payload`，按 lenient 3s 故障后宽限判定）。

命中后：服务端 live stream 记为 `connection-loss-stream`，活动 handler 记为 `connection-loss-handler`；记录带 side/procedure/stream_id/call_id/client_code/faults/age_ms/reason，在 early/late 快照间按对象去重，**不加入 strict/lenient findings**，因此已知边界不会让退出码失败但始终在 `summary.json` 与 `report.md` 可见。未命中对象继续走 #13 的逐流 `streams-not-drained`/`handler-not-exited`（strict 用 early 快照、lenient 用 late 快照）；客户端侧残留、没有调用账本/无重叠连接故障窗口的残留、以及显式停止残留均保持失败。保留原有错误码允许窗口判定与恢复探针严格要求。

**证据**（Go 1.27.5，Windows）：
- `internal/oracle/oracle_test.go` 新增 `TestConnectionLossBoundaryClassifiedSeparately`：验证连接丢失窗口内的服务端流+handler 归入两类 `KnownBoundaries` 且 strict/lenient 均 0；显式 `canceled` 残留仍报 `streams-not-drained` + `handler-not-exited` 且无边界记录；客户端侧残留仍失败；故障窗口外（超过 3s 宽限）的 `unavailable` 调用残留仍失败。
- `internal/engine/report_test.go` 新增 `TestReportSeparatesKnownConnectionLossBoundaries`：验证 report 单列边界表及无非空边界时输出 `None.`。
- `go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`light --seed 1 --duration 20s --workers 8 --services 5 --faults proxy-cut`（15,299 calls）与 `--faults nats-kill`（18,956 calls）strict/lenient PASS、known-boundaries=0。

## ADR-CL-022 帧变异/逐流计数/headerless INFO 与 `protocol-adversarial` 定向场景（#20）

**状态**：已采纳

#20 需要在不依赖随机负载与 `connectnats-go` 单测的前提下，用真实 NATS/服务端/客户端稳定命中畸形或伪造帧路径，并验证错误码、控制帧降级、能力缺失、资源释放与无串话。实现包括 `internal/fault/natsframe.go`/`proxy.go` 的帧变异、逐流计数与 headerless INFO 能力，`ExpectedErrorEmpty` oracle 规则，以及 `internal/target/connectnats/protocol_adversarial.go` 新场景。

设计：
- **`FrameMutate`**：`FrameFault` 增加 `SetHeaders`、`AppendHeaders`、`RemoveHeaders`、`ReplacePayload`/`Payload`。代理重建匹配的 NATS `HPUB`/`HMSG` 头块（保持 `NATS/1.0` 与未改 header 顺序，重算 hdr/total 长度）并按需替换 payload；可整体伪造 header 值、追加重复标量头、删除关键 header、替换 `end` JSON。`SetFrameFaults` 深拷贝这些字段，避免调用方后续修改。CLI `--frame-faults` 同步支持 `action=mutate` 及 `set_header`/`append_header`/`remove_header`/`payload` 键。
- **`PerStreamCount`**：`Count` 可在每个 `Connect-Stream` token 上独立计数（`frameRule.streamRemaining`），使“丢/复制/重排/改写第二条 msg”等规则每次调用都从新计数开始，而不是整个 run 只命中一次。未开启时保持原有全局计数语义。
- **`SetHeaderlessInfo`**：代理把新建客户端连接收到的 `INFO` 改写为 `headers:false`；已有连接保留已协商能力。`protocol-adversarial` 的 `no-header-support` 在建立独立客户端期间开启该开关并立即恢复（场景调用串行，无其他新连接），使 `nats.go` 的 `PublishMsg` 返回 `ErrHeadersNotSupported`，由库映射为 `Unimplemented`。
- **`ExpectedErrorEmpty`**：`CallRecord`/oracle 新增可选断言 `expected_error_empty`；期望码匹配但错误消息非空时报 `error-message-not-empty`（strict/lenient 都失败），用于确认 `ErrMaxPayload` 控制帧降级确实丢弃了 message。
- **`protocol-adversarial` 场景**：默认 `duration=10s`、`workers=2`、`services=8`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`；`flow_common.go` 为场景接入 100ms/400ms 对称 keepalive（共享 client/mount；客户端协议错误中止且未发 cancel 时由服务端 keepalive 快速释放 handler/流）。setup 把 `nats-server` 的 `max_payload` 降到 4096（`setup/nats-max-payload`），按 procedure 安装 27 个 variant 的规则并写入 `setup/frame-faults`；调用加互斥串行执行，避免 `FrameReorder` 在共享代理 pipe 上的持有帧被其他并发流冲刷（这是代理级 reorder 的固有限制，不修改全局转发语义）。若用户显式 `--services 5/6`，缺少对应服务 procedure 的 variant 自动跳过，`no-responders`/`status-confusion`/`no-header-support` 仍运行。
- **variant 覆盖**：客户端侧覆盖重复 `ready`、`ready` 前 `headers`/`msg`、首条消息后 `headers` 与 `Connect-Res-*`、`end` 坏 JSON、`end` metadata CR/LF/NUL 值、序号缺口/重复/重排/倒退（`sequence-regression` 把第二条 `msg` 的 `Connect-Seq` 改回 1）、缺 `Connect-Seq`、双向非法 credit（缺 `Connect-Consumed` 与超出已发送数）、错误 `ready` codec、`ready` 请求 inbox 越界；服务端侧覆盖未知帧、未知 codec、重复标量 header、procedure 与 subject 不匹配、缺 `Connect-Stream`、缺 `Connect-Protocol-Version`。能力/状态路径覆盖 `no-header-support`、`status-confusion`（脚本化对端回复同时携带 `Status: 503` 与 `Connect-Error-Code: invalid_argument`，必须按 NATS 状态得到 `unavailable` + `NATS status 503: No Responders`）和 `no-responders`（无订阅 NATS 503）。控制帧降级 `server-reject-downgrade` 把 `open` procedure 改成约 2.5 KiB 的不匹配值，使拒绝 `end` 载荷加头超过 4096 字节 `max_payload`，服务端首次发布报 `ErrMaxPayload` 后用 code-only 载荷重试，客户端得到 `invalid_argument` 且消息为空。所有 variant 设置 `ExpectedCode` 与 `ExpectedErrorContains` 或 `ExpectedErrorEmpty`，覆盖 `internal`/`invalid_argument`/`data_loss`/`unimplemented`/`unavailable`。
- **边界与互补**：不可表示 trailer 键名被丢弃但响应仍成功的细节、fuzz/协议表驱动用例仍由 `connectnats-go` 单元测试与 fuzz 负责；终止后迟到帧不可见由现有 `late-frame` 场景和 connectnats ADR-097 回归覆盖。本场景聚焦真实 NATS/进程边界上的错误码、控制帧降级、资源排空与 metrics/handler 配对。
- **兼容与测试**：新增 fault 单测 `TestProxyFrameMutateRewritesHeadersAndPayload`、`TestProxyPerStreamCountResetsForEachStream`、`TestRewriteInfoWithoutHeaders`、`TestParseFrameFaultMutateFields`，oracle 单测 `TestExpectedErrorMessageEmptyAfterDowngrade`；`profiles_test.go` 覆盖默认值与拒绝 `--faults`/`--frame-faults`。不改被测库线协议/API/默认值。

**证据**（Go 1.27.5，Windows；`bin/nats-server.exe` v2.15.4）：
- `gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`go run -race` 场景无 data race。
- 默认参数：`--seed 1` 387 calls（27 个 variant 各 14–16 次），`--seed 2` 386 calls（各 14–16 次）；均 strict/lenient PASS、warnings=0、known-boundaries=0，`handlers active=0`、最终 metrics `Live=0`（seed1 handlers 261/261，seed2 260/260）。
- `go run -race --seed 1 --duration 5s --workers 2`：192 calls，27 个 variant 各 6–8 次，handlers 136/136，active=0，Live=0，PASS。
- `--seed 3 --duration 5s --workers 2 --services 5`：196 calls，18 个 variant 各 10–12 次，handlers 156/156，active=0，Live=0，PASS；缺少服务的 variant 自动跳过。
- 开发期实跑暴露并修正：reorder/delay 共享 pipe 并发冲刷（串行执行）、帧级规则 Count 全局耗尽（PerStreamCount）、`headers-after-first-msg` 需用 reorder 而非阻塞整条 pipe 的 delay、`msg-before-ready` 改走 bidi 首条回显、重复首条响应会先触发 metadata 封口（改为复制第二条 msg）、服务端 `Connect-Stream` 缺失文案与 bidi 批量 Send 遇 early-end 的 `io.EOF` 需要再 `Receive` 取终态错误、`server-reject-downgrade` 需要把 `max_payload` 降到 4096 并用约 2.5 KiB procedure 才能同时保证请求可送达且拒绝帧触发降级。

## ADR-CL-023 Finding 分类与准入规则

**状态**：已采纳

**背景**：#18 的探针在短时间内产出多条 `F-NNN`，其中既有 F-001/F-002/F-003 这类有明确运行时影响的缺陷，也有 F-004/F-005 这类只有注册非法/保留名自定义 codec/compressor 才触发的构造期校验缺口，以及需要 handler 在上限后仍发送才触发的 F-006 边界问题。若把 `F-NNN` 等同于 bug，会诱导“为了抓 bug 而抓 bug”，把低价值配置校验包装成运行时缺陷；需要把分类、准入和严重度规则固化到仓库文档，并在 finding 元数据与主 README 强制执行。

**决策**：

1. **四类分类**：`bug`（文档化用法/合法配置/契约内 handler 或对端下产生用户可观察错误结果，或异常对端仅凭网络输入触发正确性/资源/安全问题，或库显式承诺的服务端边界未兑现且客户端可观察）；`hardening`（仅非法/极端/反直觉配置、错误 hook 命名等才可达，实质为构造期校验加固）；`known-boundary`（已有文档/ADR 明确声明的限制或取舍）；`harness`（chaoslab 自身场景/代理/oracle 缺陷，不是目标库问题）。只有 `bug` 计入 bug 数；`hardening` 保留 `F-NNN` 仅用于追溯。
2. **bug 准入检查**：必须有真实可观察影响（错误响应/错误码、重复执行或副作用、取消/终止丢失、挂起、资源泄漏/耗尽、错路由/串话、恢复失败、安全边界失效）；必须在文档化用法、合法配置、契约内对端/handler 或异常网络输入下可达；不得与既有 known boundary 重复；必须给出固定版本、最小复现与修复前实际输出；同一根因不拆多个 finding；必须写明触发前提（如需要 handler 忽略 ctx），前提苛刻时降低严重度并明确说明。
3. **严重度口径**：高=默认配置下协议 MUST/资源上界破坏、handler 长时间滞留/槽耗尽/副作用/健康调用失败；中=非默认但文档推荐的选项组合下错误结果且恢复可用；中低/低=需要 handler 违反契约、异常对端或罕见配置前提的边界问题，以及 hardening 加固。
4. **文档落地**：新增 `docs/findings/README.md` 作为分类与准入规则、严重度、当前登记表与新 finding 格式的唯一入口；每个 `docs/findings/F-*.md` 开头必须写 `分类` 与 `严重度`；`README.md` 的「已知 finding 与加固项」列表显示分类；历史编号不重排、不删除，分类字段决定是否计入 bug 数。
5. **当前重分类**：F-001/F-002/F-003 保持 `bug`（高/高/中高）；F-004/F-005 从“严重度中”调整为 `hardening`（低），不计入运行时 bug finding；F-006 标为 `bug（边界正确性）`、严重度中低（需 handler 超过上限仍 Send 或过期返回 nil 才触发）；`max_subscriptions` 静默放行 P1-01、`Shutdown` 不排空、`Transport.Close` 无超时、C6 锁内发布等维持 `known-boundary`，不重复登记为 finding。

**证据**：`docs/findings/README.md` 记录完整分类表、准入检查、严重度、当前登记与格式；`README.md` 已知 finding 列表已按分类标注；F-001 ～ F-006 文档已写入分类与调整后的严重度。

**已否决**：

- **把 `F-NNN` 数量当作 bug 数**：会让只接受非法自定义 hook 名称的构造期校验与运行时正确性问题同权，扭曲后续投入方向。
- **删除或重排 F-004/F-005 的编号**：历史 PR/文档引用需要可追溯；保留编号并标 `hardening` 更诚实。
- **把所有边界问题都归为 `hardening`**：F-006 能导致客户端收到迟到的成功响应，属于边界正确性问题，应按 `bug` 记录并写明触发前提与中低严重度；只有非法配置才可达的才是 hardening。

**后果与复查条件**：新增 finding 必须先过分类与准入检查，hardening 不再计入 bug 成果；若后续发现新的运行时问题仍按 bug 正常开 finding/repro/修复 PR。分类定义或 `known-boundary` 清单变化时，同步 `docs/findings/README.md`、主 README 与受影响 finding 元数据。

## ADR-CL-024 `resource-limits` 资源与选项矩阵定向场景（#18）

**状态**：已采纳

#18 的探针矩阵此前只存在于 `repro/optionmatrix`，需要固化为真实 NATS 进程与代理链路下的定向场景，并把「预期错误码 + 资源归零」从探针断言提升为运行期 oracle 与逐 variant 断言。新增 scenario `resource-limits`（level 同名），默认 `duration=10s`、`workers=2`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`；实现位于 `internal/target/connectnats/resource_limits.go` 及 `resource_limits_{admission,budget,flow,codec}.go`，复用 `executeFlowScenario` 的 micro、metrics、资源快照与双 oracle；`callPlan.LimitsVariant` 进入 `invokeResourceLimits`。

设计：
- **逐调用隔离**：每次调用使用唯一服务子树（`limits.wNNcNNNNN/vNN`）与独立 NATS 服务端/客户端连接、`Mount` 与 `Transport`，避免并发 variant 共享 queue group 或把不同选项限制的请求混到同一挂载；服务端与客户端分别用 `NewStreamTracker` 包装 `r.metrics` 的 `server:limits`/`client:limits` side，并叠加 `observeHandler` 与逐调用 active handler 计数。每次调用后等待 handler 退出、两侧 `Live==0` 且 `Started==Ended`；不归零时覆盖为 `Internal` 错误使 strict/lenient 同时失败，并在 `events.jsonl` 写 `load/limits-check`（variant/错误码/回调计数/handler 计数/drain_error）。
- **四组 34 个 variant**：
  - 并发与准入：`server-concurrent-slot`（一元与帧式共用服务端槽、槽占用时拒绝、释放后可复用）、`client-concurrent-slot`（客户端槽由未关闭流占用、Close 后释放）、`unary-deadline-required`（仅拒绝无 deadline 一元调用且不占槽，帧式不受影响）。
  - 字节预算：`server-read-max`/`server-stream-max`/`client-read-max`/`client-stream-max`/`client-send-max`/`server-send-max`（12 字节有效 proto 边界：恰好成功、+1 字节 `resource_exhausted`，被拒路径不运行 handler 或 handler `Send` 收到 `resource_exhausted`）、`header-max-request`/`header-max-response`（原始请求/响应 header 恰好等于预算成功、+6/+1 字节 `resource_exhausted`）、`compress-at-threshold`/`below-threshold-oversized`（203 字节请求达到 `WithCompressMinBytes` 时 gzip 压缩后按压缩尺寸通过 `WithSendMaxBytes`；阈值 +1 时未压缩按明文尺寸被本地拒绝）。
  - 流控与计时：`window-one-credit`（窗口 1 下第二次 `Send` 等 credit，150ms 内不得返回）、`window-zero-burst`（窗口 0 + stream budget 下 32 条突发全部被接收）、`stream-max-exact`（`WithWindow(0)+WithStreamMaxBytes(8)` 两条 4 字节消息恰好成功）、`open-embedded-over-budget`（open 内嵌首消息 100 字节超过 stream budget 8，handler 前 `resource_exhausted: stream buffered`）、`client-send-stall`（120ms 客户端 stall 超时 `resource_exhausted` 后流仍可用）、`server-send-stall`（100ms 服务端 stall 超时后客户端先收到首条消息再收到 `resource_exhausted`）、`stream-idle-timeout`（150ms 仅 ping 流被回收为 `deadline_exceeded`，handler ctx 为 `context.Canceled`）、`keepalive-symmetric-ok`（对称 50/200ms keepalive 让 600ms 空闲流存活）、`keepalive-one-sided`（一侧禁用后在 250ms 超时以 `unavailable: server sent no frame` 结束）、`max-call-duration`（150ms 上限对忽略 ctx 的 handler 返回 `deadline_exceeded`，handler 返回前仍占槽，迟到 `Send` 失败，释放后调用恢复）。
  - codec/压缩/元数据/帧预算：`codec-json`（服务端同时接受 proto/json、客户端 json 往返）、`compression-gzip`（双向 `WithCompressMinBytes(0)`，服务端 `RequestEncoding` 与客户端 `ResponseEncoding`/`SendStats`/`ReceiveStats` 均确认 gzip）、`unknown-request-encoding`（原始请求 `zstd` 得到 `unimplemented: unknown compression`，handler 不运行）、`bad-gzip-request`（标记 gzip 的坏正文得到 `internal: decompress`）、`metadata-passthrough`（多值、大小写规范化与非法 base64 的 `-Bin` 值双向原样透传）、`duplicate-header-canonicalization`（原始请求同时带 `Connect-Req-X-Dup` 与 `connect-req-x-dup` 得到 `internal: duplicate header`，handler 不运行）、`framed-response-header-budget`（2048 字节响应 metadata 在 300 字节头预算下 `resource_exhausted`）、`framed-trailer-unbounded`（500 字节 trailer 在 300 字节头预算下解码成功）、`framed-response-metadata-budget`（三个各 100 字节 `Connect-Res-*` headers 帧逐帧未超但累积超 300 字节，`resource_exhausted: response metadata`）、`unknown-response-encoding`（原始 bidi `ready` 声明 `zstd` 得到 `unimplemented: unknown response encoding`）、`compressed-identity-frame`（identity 编码的 `msg` 带 `Connect-Compressed: 1` 得到 `internal` 含 `Connect-Compressed`）。
- **oracle 与 fixture**：每个 variant 用 `ExpectedCode`/`ExpectedErrorContains` 断言错误码与关键文案；成功 variant 继续走既有 digest/消息计数/响应 header 与 trailer 精确匹配；`internal/oracle/oracle_test.go` 新增 `TestResourceLimitsExpectedErrorAndZeroLiveFixture` 固定「预期矩阵错误 + Live=0 通过、错误码不符或残留流失败」判定。逐 variant 的 handler 退出、流配对与最终 `Live==0` 仍由现有 `handler-not-exited`/`stream-pairing`/`streams-not-drained` 与 `EvaluateResources` 兜底。
- **已知边界（不计 finding）**：一元错误响应正文不受 `WithReadMaxBytes`/`WithStreamMaxBytes` 约束且错误正文不按压缩头解压（`protocol.md` §8；450 字节错误正文在 32 字节预算下完整解码，gzip 标记错误正文报 `malformed end stream`）；`-Bin` 元数据值不校验 base64 而原样透传（`protocol.md` §6.3 与 connect-go websocket 约定，调用方用 `connect.EncodeBinaryHeader` 预编码）；帧式 trailer 不受 `WithHeaderMaxBytes` 限制（`design.md` §12.3）；`WithHeaderMaxBytes` 计入整帧全部 header（含 ready/协议头，ready 帧约 155–192 字节，预算过小会先拒绝 ready）；open 内嵌首消息计入 `WithStreamMaxBytes`，超限在 handler 前拒绝。构造期选项校验（负值、`WithWindow(0)` 必须配 `WithStreamMaxBytes`、keepalive `timeout >= 2*interval` 等）仍由 `repro/optionmatrix` 探针覆盖，按分类规则归 `hardening` 不计入 bug。
- **不修改被测库**：不改变线协议 v1、Go API 签名或选项默认值；`connectnats-go` 只读复用。

**证据**（Go 1.28rc1，Windows；`bin/nats-server.exe` v2.15.4）：
- `CHAOSLAB_REPRO=1 go test ./repro/optionmatrix -run 'TestProbe' -count=1 -timeout 180s` 通过（两批探针文件覆盖上述边界与构造期校验）。
- `gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`profiles_test.go` 覆盖 `resource-limits` 默认值与拒绝 `--faults`/`--frame-faults`。
- 短跑 `resource-limits --seed 1 --duration 5s --workers 2 --services 5`：161 calls，34 个 variant 全部命中，`drain_errors=0`，handlers 148/148 active=0，late metrics `Live=0`，strict/lenient PASS；`go run -race` 同参数 158 calls PASS。
- 默认参数：`--seed 1` 309 calls（34 个 variant 全部命中，各 8–12 次），handlers 282/282 active=0，`drain_errors=0`，strict/lenient PASS；`--seed 2` 307 calls PASS。
- 开发期实跑暴露并修正的 harness 问题：`client-concurrent-slot` 主方法 spec 误用 unary 形状导致客户端槽在收到响应后释放（改为 server-stream 形状，无 deadline 的拒绝调用另建 unary side method）；`server-read-max` 与 `bad-gzip-request` 断言 handler 不运行有误（两者 handler 会启动后在 `Receive` 报错，移除该断言）；原始请求 reply subject 的 token 结构使所有调用共用 streamID `limits`，在当前 `server:limits` side 上并发触发 `stream-pairing` 误报（改为把唯一 procedure 压平为单 token 的 `_INBOX.lim.<token>.resp`/`.req`）。

## ADR-CL-025 `replica-failover` 多 mount、queue group 与 micro 一致性定向场景（#21）

**状态**：已采纳

#21 需要把多 mount 并存、`WithQueueGroup` 分布、主 mount `Shutdown` 后 replica 接管、重新 `Mount` 后 generation 路由与 `$SRV.PING/INFO/STATS` 一致性从零散探针/随机负载提升为确定性定向场景。新增 scenario `replica-failover`（level 同名），默认 `duration=10s`、`workers=1`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`；实现位于 `internal/target/connectnats/replica_failover.go`，复用 `executeFlowScenario` 的 initial/final micro checks、metrics 与资源快照；固定执行 3 轮（不依赖随机负载时长），每轮在同一 NATS 进程与共享客户端上验证下列不变量，失败时写入 `load/replica-check` 事件与合成 `MicroCheck`（非 OK 的检查由 oracle 以 `micro-check` 在 strict/lenient 同时失败）。

每轮不变量：
- **queue group 分布**：主 mount 与 replica mount 同时在线时，对 replicated service 的 32 次 `Ping` 必须同时增加 `server:primary#gN` 与 `server:replica#g1` 的 `Ended` 计数（两者都大于 0）；remount 后的新 generation 再发 24 次调用，同样必须由新 primary 与 replica 双方分担。
- **Shutdown 后 replica 接管**：对主 mount 调用 `Service.Shutdown` 后，旧 generation 的 `$SRV.PING.<name>` 必须不再应答（`microRequest` 返回错误），replicated service 的 8 次调用全部成功且计数只落在 replica mount；非 replicated service 的 3 次调用必须为 `unavailable`（计划显式写 `ExpectedCode=unavailable`，由 oracle 校验，不视为故障期外错误）。
- **remount 后新 generation**：重新 `Mount` 主服务子树（含 `WithMicroDiscovery`）后 generation 递增为新的 `server:primary#gN`；`$SRV.PING.<name>` 的实例 ID 必须与上一 generation 不同，name/version 与原期待值一致；`$SRV.STATS.<name>` 在新 generation 上计数器从 0 开始，随后对非 replicated service 的 2 次调用使真实路由打到新 generation 且 `STATS` 的 `Ping` endpoint `NumRequests==2`。
- **未知 discovery 与并发读取**：`$SRV.PING.<name>-missing` 必须返回错误；3 轮结束后 8 个并发 `$SRV.PING.<name>` 必须全部返回同一个当前 generation ID。最终 `executeFlowScenario` 的 final micro checks 继续校验全部服务的 PING/INFO 身份与 endpoint/queue group，并用最终 generation 的 metrics side 对账 STATS 的 requests/errors（oracle 原有 `micro-metrics-mismatch` 规则）。

**边界与不做**：
- 场景不修改被测库，也不注入代理/连接故障；跨机重连、多 endpoint failover、Transport/Client churn 留给 #22，lame-duck/ACL/reload 等环境类仍属于后续 Linux 拓扑任务。
- 只验证真实 `nats-server` 单进程上的 queue group 与 micro 适配器行为；不把多进程/集群 route 分布写成已验证。
- 运行结果未发现 `connectnats-go` 新缺陷，因此不新增 finding/编号，仅登记场景与运行证据。

**证据**（Go 1.28rc1，Windows；`bin/nats-server.exe` v2.15.4）：
- `gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...` 通过；`profiles_test.go` 覆盖 `replica-failover` 默认值与拒绝 `--faults`/`--frame-faults`。
- `go run ./cmd/chaos run --scenario replica-failover --seed 1`：213 calls（204 ok + 9 预期 `unavailable`），handlers 204/204 active=0，28 项 `load` 断言全部通过，最终 micro checks 53 项（initial/final PING/INFO/STATS）0 失败，strict/lenient PASS、known-boundaries=0；`--seed 2`：213 calls PASS；`go run -race` 同参数 213 calls PASS。

## ADR-CL-026 `reconnect-patterns` 长断网、多 endpoint、重连风暴与 Transport churn 定向场景（#22）

**状态**：已采纳

#22 需要覆盖 `nats.go` 重连边界、代理故障恢复与连接/传输生命周期：长断网超过 `MaxReconnects`、多 endpoint failover、重连风暴下的挂起调用归属、订阅重建与 queue-group 成员变化、Transport/Client churn，并为 #17 重叠故障调度沉淀可复用的合成 `FaultWindow` 记录方式。新增 scenario `reconnect-patterns`（level 同名），默认 `duration=10s`、`workers=1`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`；实现位于 `internal/target/connectnats/reconnect_patterns.go`，`callPlan` 增加仅 harness 内部使用的 `ClientOverride`，使挂起调用、closed transport 调用与 churn 调用都能进入同一调用账本并由双 oracle 判定。场景把每段故障窗口写入 `r.recordFault`（kind 为 `proxy-cut`/`proxy-flap`/`client-restart`/`client-shutdown`，展开到 `faults.jsonl` 与 oracle 允许码集合），内部断言写入 `load/reconnect-check` 与非 OK 合成 `MicroCheck`（失败时 `micro-check` 在 strict/lenient 同时失败）。

三阶段：
- **长断网超过 MaxReconnects**：独立客户端连接使用 `nats.MaxReconnects(2)`、40ms ReconnectWait 与 5–10ms jitter；对 service 0 `Slow` unary 发起挂起调用，30ms 后 `proxy.Cut()` 并保持 700ms。断言连接最终 `IsClosed()`（重连额度耗尽）、挂起调用以传输类错误返回（记录 `proxy-cut` 窗口，oracle 按窗口允许 `unavailable`/`deadline_exceeded`/`data_loss`）、同一已关闭 Transport 的下一次调用返回 `unavailable`、客户端 `StreamTracker` 归零；恢复 proxy 后新建独立连接/Transport 的调用必须成功。
- **多 endpoint failover**：在同一 NATS 进程前创建两个额外 loopback 代理 A/B，独立客户端使用 `nats.DontRandomize()` + 两个 URL 首先连 A；初始调用成功后在 A 上发起挂起 `Slow` 调用并于 30ms 后只 `Cut` A。断言客户端在不切主代理（mount 保持在线）的情况下重连到 B、B 上后续调用成功、挂起调用要么成功要么以允许的传输类错误结束，并记录 `proxy-cut` 窗口与资源归零。该验证只覆盖同进程双 loopback endpoint，不等价于跨主机 DNS/多集群 failover。
- **重连风暴与 Transport churn**：先 `Shutdown` replica mount 改变 queue-group 成员，再对主代理执行 6 轮 50ms cut / 60ms restore（总计约 1.5s），期间并发 worker 混合发起 unary 与 server-stream 调用（无 `ExpectedCode`，成功走完整摘要/metadata 校验，失败仅在 `proxy-flap` 窗口允许码集合内）；结束后恢复链路、等待全部连接重连并重新 `Mount` replica（新 generation side），断言共享 Transport 与 mount 恢复后 unary/stream/replica 调用成功，且 replicated service 的 32 次调用重新由 primary 与 remounted replica 双方分担。随后分别用挂起 `Slow` 调用验证 `Transport.Close` 与 `Transport.Shutdown` 会中止在途调用并释放流资源（记录 `client-restart`/`client-shutdown` 窗口），新建 Transport 调用成功。
- **语义边界**：`MaxReconnects` 耗尽后 `nats.Conn` 永久关闭，connectnats 不自动重建 Transport，调用方需要新建连接/Transport；core NATS 不重传，挂起请求不会在重连后重放，失败调用仍遵循 at-most-once；重连风暴期间部分调用可能成功、部分以传输类错误结束，场景不保证每次风暴的调用条数固定（调度相关），仅保证内部断言与 oracle 通过。不修改被测库线协议/API/默认值，跨机 WAN、route 分区、NATS 集群 endpoint 列表与长时 soak 仍不在本轮验证范围。

**证据**（Go 1.28rc1，Windows；`bin/nats-server.exe` v2.15.4）：
- `gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`profiles_test.go` 覆盖 `reconnect-patterns` 默认值与拒绝 `--faults`/`--frame-faults`。
- `--seed 1`：45 calls（40 ok + 5 错误，含长断网挂起/关闭 Transport/端点 failover 挂起与 churn 调用），19 项内部断言 0 失败，5 个合成故障窗口（proxy-cut 700ms、proxy-cut 91ms、proxy-flap 1509ms、client-restart/client-shutdown），handlers 43/43，strict/lenient PASS、known-boundaries=0；`--seed 2`：45 calls PASS。
- `go run -race --seed 1`：63 calls（57 ok + 6 错误），19 项断言 0 失败，handlers 60/60，strict/lenient PASS；风暴期间调用条数随调度波动，属预期。

## ADR-CL-027 `burst` 负载形状矩阵定向场景（#23）

**状态**：已采纳

#23 需要把原先“保留”的 `burst` 场景实现为确定性的负载形状矩阵，覆盖零消息流、payload 0/1 字节与 1 MiB 边界、长 server/client/bidi 流以及多形状并发混合负载，同时保持成功摘要、metadata、handler 退出与资源归零断言。新增 scenario `burst`（level `model.LevelBurst`），默认 `duration=10s`、`workers=2`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`；实现位于 `internal/target/connectnats/burst.go`，复用 `executeFlowScenario` 的 initial/final micro checks、metrics 与资源快照。场景固定执行 2 轮，每轮顺序验证 9 个形状用例并在同一共享客户端上并发发起 6 个混合用例（总计每轮 15 calls、每轮 30 calls）：

- **零消息流**：server-stream `Count(0)`、client-stream 0 条请求（仍返回 1 条空聚合响应）、bidi 0 条请求（`CloseSend` 后 EOF），期望消息数/发送数与空摘要由 oracle 校验。
- **payload 边界**：unary 空 payload（0 字节）、1 字节、1 MiB（经 NATS 基线 `max_payload: 8 MiB`），回显摘要精确匹配。
- **长流**：server-stream 512 条、client-stream 256 条（每条 0–16 字节聚合响应）、bidi 128 条（交错回显），在默认窗口下依赖 credit 循环完成。
- **混合并发**：并发执行小 unary、1 MiB unary、128 条 server-stream、64 条 client-stream、64 条 bidi 与 replicated service unary，验证共享客户端上的多形状并发不串流、不破坏摘要与响应 metadata；每轮把结果写入 `load/burst-check`，失败时合成非 OK `MicroCheck`（oracle `micro-check` 失败）。

**边界**：发送阻塞、慢读队列溢出与流控恢复仍由 `credit-stall`、`slow-consumer` 与 `resource-limits` 覆盖，`burst` 不重复实现这些故障注入；`burst` 的混合并发负载可作为 #17 重叠/复合故障调度的基础，但本切片尚未实现重叠故障计划器。构造期选项校验与非法配置仍不在本场景内统计。

**证据**（Go 1.28rc1，Windows；`bin/nats-server.exe` v2.15.4）：
- `gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`profiles_test.go` 覆盖 `burst` 默认值、`burst` 不再被拒绝，以及拒绝 `--faults`/`--frame-faults`。
- `--seed 1`：30 calls 全部 `ok`，2 轮 `burst-check` 均 ok，handlers 30/30 active=0，late metrics `Live=0`，strict/lenient PASS；`--seed 2`：30 calls PASS；`go run -race`：30 calls PASS（无 data race）。

## ADR-CL-028 `compound-faults` 重叠/复合故障调度与重叠关系记录（#17）

**状态**：已采纳

#17 需要让故障窗口真正重叠/并发，并让 oracle 按重叠窗口的允许码并集判定，同时在 `faults.jsonl`/`events.jsonl` 暴露重叠关系，且验证恢复与资源归零。新增 scenario `compound-faults`（level 同名），默认 `duration=10s`、`workers=2`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`；实现位于 `internal/target/connectnats/compound_faults.go`。固定 2 轮，每轮依次运行 3 个确定性重叠 profile（相对偏移固定、同输入可重放；worker 的调用序列由 seed 决定），每个 profile 并发启动两个 `r.runFault` 窗口：

- `proxy-delay + client-cancel`：`proxy-delay` 在 0ms 开始持续 700ms，`client-cancel` 在 150ms 开始持续 700ms（重叠约 550ms），覆盖“延迟 + 取消/超时”复合故障；oracle 按两个窗口允许码并集（`deadline_exceeded`/`unavailable`/`canceled`）。
- `proxy-flap + service-shutdown`：`proxy-flap` 0ms/800ms，`service-shutdown` 150ms/800ms（重叠约 650ms），覆盖连接抖动期间主 mount `Shutdown` 与窗口结束后 `Mount` 恢复；允许码并集包含 `unavailable`/`deadline_exceeded`/`data_loss`/`canceled`。
- `proxy-bandwidth + client-restart`：`proxy-bandwidth` 0ms/800ms，`client-restart` 200ms/800ms（重叠约 600ms），覆盖限速下重建客户端 Transport 并 `Close` 旧 Transport；允许码并集包含 `deadline_exceeded`/`unavailable`/`canceled`。

调度与记录：
- **并发窗口**：`runFault` 仍负责 `recordFault`/`beginFault`/`endFault`/事件；scenario 用 goroutine + `sleepUntil(start+offset)` 并发启动各窗口，等全部窗口结束与 `r.cfg.Settle` 后停止 worker。`model.FaultWindow` 新增 `OverlapWith []string`（`json:"overlap_with,omitempty"`）；`recordFault` 在追加前检查与已记录完成窗口的区间相交并记录对方 ID（排序），写入 `faults.jsonl` 并在 `events.jsonl` 追加 `load/fault-overlap` 完成事件；`runFault` 的 `fault-begin` 事件新增 `active_faults`，开始时有活动故障还追加一条 `load/fault-overlap` 起始事件。场景结束时写 `load/fault-overlaps` 汇总记录的重叠图。
- **oracle**：复用既有 `overlappingFaults`/`allowedStrict`/`allowedLenient` 逻辑，按调用与每个窗口的时间相交计算并集；场景每轮每个 profile 断言新增至少一个带 `OverlapWith` 的窗口且恢复调用（unary/server-stream/replicated unary）全部成功，失败合成非 OK `MicroCheck`（`micro-check` 在 strict/lenient 同时失败）。
- **可重复时序与边界**：复合场景使用固定相对偏移（0/150/200ms）与固定窗口时长，不依赖调度顺序生成时间；通用 `light`/`heavy` 的 `--faults` 顺序调度仍保持原顺序语义，不自动改为重叠。`nats-kill + max-payload` 这类同时拥有单个 `nats-server` 进程重启权的组合未纳入：两个 `applyFault` 会并发重启同一进程，属于当前单进程 harness 的已知不兼容边界，未声称已验证。重叠代理故障仅包含不互相覆盖代理全局状态的组合（delay/flap/bandwidth 与 cancel/shutdown/client-restart）。不修改被测库线协议/API/默认值。

**证据**（Go 1.28rc1，Windows；`bin/nats-server.exe` v2.15.4）：
- `gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`profiles_test.go` 覆盖 `compound-faults` 默认值与拒绝 `--faults`/`--frame-faults`。
- `--seed 1`：1998 calls（1402 ok + 596 错误，全部落在重叠窗口允许码内），12 个故障窗口（6 个 profile 实例，每个第二个窗口记录 `overlap_with` 第一个窗口），6 项 `compound-check` 全部通过，handlers 1708/1708，strict/lenient PASS、known-boundaries=0；`--seed 2`：1803 calls PASS；`go run -race --seed 1`：1809 calls PASS（无 data race）。

## ADR-CL-029 自测加固：oracle fixture 矩阵、确定性重放、schema 版本与资源阈值校准（#27）

**状态**：已采纳

#27 要求随着新场景补齐 oracle 双口径 fixture、同 seed 确定性重放自测、`summary.json`/`calls.jsonl` schema 版本字段，以及 strict/lenient 资源阈值边界校准。实现分布在 `internal/model/model.go`、`internal/target/connectnats/{call.go,runner.go}`、`internal/oracle/fixtures_test.go`、`internal/target/connectnats/replay_test.go` 与 `internal/artifact/store_test.go`。

内容：
- **Schema 版本**：`model.SchemaVersion = "1.0"`；`Summary` 新增 `schema_version` 字段（`buildSummary` 写入），`CallRecord` 新增 `schema_version` 字段（每次 `executeCall` 写入）；`summary.json` 全部调用记账与 `calls.jsonl` 每行都带同一版本号，消费者可据此识别不兼容变更。`artifact/store_test.go` 验证 JSONL/JSON 落盘含 `schema_version` 且 `Close` 幂等；实跑 `burst --seed 1` 生成的 `summary.json` 与 30 行 `calls.jsonl` 均为 `1.0`。
- **确定性重放自测**：`TestSeedDeterministicReplay` 固定同一 seed 下拓扑、`loadWorker` 前 32 个调用计划与 payload 字节完全一致，不同 seed 的 payload 字节与首个 worker 计划不同；运行时调度/真实时间仍不以逐字节确定承诺（见「确定性」节）。
- **oracle fixture 矩阵**：`fixtures_test.go` 新增 `TestOverlappingFaultUnionFixture`（重叠 `proxy-flap`+`service-shutdown` 的 strict 允许码并集；`canceled` 在仅 `proxy-flap` 窗口下 strict 失败而 lenient 通过）、`TestOutcomeAndProtocolFixtures`（`hang`/`escaped-panic`/`protocol-violation` 双口径）、`TestResourceThresholdCalibration`（goroutine/fd 8/32、heap 64/256 MiB 的严格/宽松边界：等于阈值通过、+1 触发；strict-only 与双口径各有断言）。连同既有 `oracle_test.go` 的期望错误/取消/流配对/handler/cancel/连接丢失边界/资源 fixture 与 `resource-limits` fixture，覆盖新场景的错误码与资源归零语义。
- **阈值校准**：以测试固定现有阈值语义——goroutine delta `>8` strict、`>32` lenient；fd delta `>8` strict、`>32` lenient；heap growth `>64 MiB` strict、`>256 MiB` lenient；等于阈值不报。未改变运行期阈值数值，只把边界纳入门禁，后续调整需同步本 fixture 与文档。
- **不修改被测库**：仅 chaoslab 自身 schema/自测/文档，不改变 `connectnats-go` 或线协议。

**证据**（Go 1.28rc1，Windows）：
- `gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过。
- 实跑 `burst --seed 1`（30 calls）：strict/lenient PASS；`summary.json` `schema_version="1.0"`，`calls.jsonl` 30/30 行 `schema_version="1.0"`。

## ADR-CL-030 本地 Docker 三节点集群与 `cluster-smoke` 外部集群目标骨架（#15/#16/#24 基础）

**状态**：已采纳

为了让集群/route/micro 测试在可控、可销毁环境进行，同时不污染共享开发集群（`sys.dev`/`veas.dev`），新增本地 Docker 三节点 NATS 集群与 `cluster-smoke` 外部 target 场景：

- **`deploy/docker/`**：`docker-compose.yml` + `nats-1/2/3.conf`，镜像固定 `nats:2.15.4`，3 节点组成 `chaoslab` cluster，内部 route 端口 `6222`，宿主客户端端口映射为 `14222/14223/14224`（node-1 monitoring `18222`），避开本机可能占用的默认 4222。README 给出 `docker compose up -d` / `down -v` 与运行命令。仅用于本地一次性测试环境。
- **外部集群目标**：`model.Config` 增加 `ClusterURLs`，CLI 增加 `--cluster-urls`（逗号分隔）；仅 `cluster-smoke` 允许且必须提供，其他场景设置该参数会在 `ResolveConfig` 被拒绝。`Runner.setup` 检测到 `ClusterURLs` 时走 `setupCluster`：不启动本地 `nats-server`，不创建 loopback 代理，直接连接外部 URL；client/monitor 使用全部 URL，primary mount 只连第一个 URL、replica mount 只连第二个 URL（不足两个时回退全部），从而在真实 cluster route 上验证跨节点路由和 queue-group 分布。事件 `setup/cluster-target`、`setup/cluster-nodes` 记录 URL 与实际 `ConnectedServerName`。
- **`cluster-smoke` 场景**：默认 `duration=10s`、`workers=1`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝 `--faults`/`--frame-faults`。加载阶段两轮对全部服务跑 unary/client-stream/server-stream/bidi 四形状；随后对 replicated service 发 32 次调用并用 metrics side 增量断言 primary 与 replica 双方均分担（`cross-node-queue-group`）；再验证 `$SRV.PING/INFO/STATS` 与未知 discovery 名称拒绝。`executeFlowScenario` 的 initial/final micro checks 继续由 oracle 校验身份/endpoint/queue group，并按最终 primary generation 的 metrics side 对账 STATS（`micro-metrics-mismatch`）。内部检查写入 `load/cluster-check` 与合成 `MicroCheck`（失败时 strict/lenient 同时失败）。
- **边界**：本轮只完成集群连通性、跨节点路由、queue-group、micro 发现与 STATS/metrics 对账的**只读/非破坏性骨架**；容器 stop/start、route 分区、netem、reload、lame-duck、ACL/auth、TLS、leaf/gateway、长时 soak 等破坏性或拓扑故障后端尚未接入，`cluster-smoke` 不声称覆盖这些项。未修改 `connectnats-go` 线协议/API/默认值。共享 context `sys.dev`/`veas.dev` 不作为破坏性故障目标。

**证据**（Windows Docker Engine 29.10.2 linux/amd64，Go 1.28rc1，`nats:2.15.4` 容器 3 节点）：
- `docker compose -f deploy/docker/docker-compose.yml up -d` 后 3 容器 Up；`go run ./cmd/chaos run --scenario cluster-smoke --seed 1 --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224`：72 calls 全部 ok，handlers 72/72，strict/lenient PASS、known-boundaries=0；事件记录 `primary_server=nats-1`、`replica_server=nats-2`、`client_server=nats-3`、`monitor_server=nats-2`，queue-group `primary_delta=13 replica_delta=19`，`$SRV.PING`/`INFO`/`STATS`（requests=8）均通过；`--seed 2` 72 calls PASS；`go run -race` 72 calls PASS。
- `gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`profiles_test.go` 覆盖 `cluster-smoke` 默认值、缺少 `--cluster-urls` 拒绝、非集群场景携带 `--cluster-urls` 拒绝、非空 faults/frame-faults 拒绝。验证后已 `docker compose down -v` 清理容器与网络。

## ADR-CL-031 `cluster-faults` Docker 集群节点 kill/优雅停止与主节点 failover（#15/#16 续）

**状态**：已采纳

在 ADR-CL-030 的 Docker 三节点集群与外部目标骨架之上，补齐第一版集群故障后端与 `cluster-faults` 场景：

- **稳定容器名**：`deploy/docker/docker-compose.yml` 为三节点设置 `container_name: chaoslab-nats-1/2/3`；新增 `model.Config.ClusterContainers` 与 CLI `--cluster-containers`（顺序与 `--cluster-urls` 一一对应）。`cluster-faults` 要求至少两个 URL 与容器且长度一致；`cluster-smoke` 不允许带容器参数，其他场景不允许 cluster 参数；两者都拒绝非空 `--faults`/`--frame-faults`。
- **Docker 故障后端**：`cluster_faults.go` 通过 `docker kill`、`docker stop -t 2`、`docker start` 与 `docker inspect -f {{.State.Running}}` 控制一次性本地容器；不启动本地 `nats-server`，不创建 loopback 代理。每次 down/restart 区间写入 `FaultWindow`（`nats-kill`/`nats-stop`，target `cluster:<container>`）写入 `faults.jsonl`/`events.jsonl`。
- **场景流程**：`cluster-faults` 默认 `duration=10s`、`workers=1`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`。
  1. 基线：replicated service 的 queue-group 在 primary（node1）与 replica（node2）两个真实节点间分布（16 次调用两侧 metrics 均增长）。
  2. `docker kill` replica 节点：确认容器停止；primary 继续服务 replicated 与 non-replicated 调用；`docker start` 后等待连接重连与队列重分布。
  3. `docker stop -t 2` replica 节点：验证容器内真实优雅停止（不是 Windows 回退 Kill）期间 primary 继续服务，重启后 replica 重新加入 queue group。
  4. `docker stop -t 2` primary 节点：non-replicated service 调用断言 `unavailable`（计划显式 `ExpectedCode`，oracle 校验）；replicated 调用全部成功并由 replica 接管；重启 primary 后 non-replicated 路由与 micro discovery 恢复、queue-group 重新跨节点分布；最终 micro checks 与 oracle 按 primary metrics side 对账 STATS。
  每次断言写 `load/cluster-check` 与合成 `MicroCheck`；分布检查在重启后最多 3s 内轮询，允许 route 重建的短暂窗口。
- **边界**：本轮只实现节点 kill/优雅 stop/start 与主节点 failover；route 分区、netem、reload、lame-duck、ACL/auth、TLS、leaf/gateway、跨机 WAN、长时 soak 仍未接入集群故障后端。`cluster-faults` 必须指向本地一次性 Docker 容器（`docker inspect` 校验运行状态），不得用于 `sys.dev`/`veas.dev` 等共享 context。未修改 `connectnats-go` 线协议/API/默认值。

**证据**（Windows Docker Engine 29.10.2 linux/amd64，Go 1.28rc1，`nats:2.15.4` 3 节点容器）：
- `gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`profiles_test.go` 覆盖 `cluster-faults` 默认值、容器数量/长度不匹配、非集群或 `cluster-smoke` 携带容器参数、非空 faults/frame-faults 拒绝。
- 实跑 `cluster-faults --seed 1 --cluster-urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224 --cluster-containers chaoslab-nats-1,chaoslab-nats-2,chaoslab-nats-3`：96 calls（93 ok + 3 预期 `unavailable`），7 项 `cluster-check` 全部通过（基线/恢复分布分别 primary/replica 两侧均有计数，primary 停机期间 replica 接管且 non-replicated 为 unavailable），3 个故障窗口（replica `nats-kill`、replica `nats-stop`、primary `nats-stop`），handlers 93/93，strict/lenient PASS、known-boundaries=0；`--seed 2` 96 calls PASS；`go run -race` 96 calls PASS（无 data race）。每次运行约 30s（容器重启等待）。验证后已 `docker compose down -v` 清理。

## ADR-CL-032 `cluster-network-faults` 节点网络分区与集群 netem（#16/#24 续）

**状态**：已采纳

在 Docker 三节点集群上补充网络故障后端与 `cluster-network-faults` 场景：

- **网络命名空间 sidecar**：`deploy/docker/docker-compose.yml` 为每个 NATS 节点增加 `chaoslab-net-1/2/3`（`nicolaka/netshoot:v0.13`，`network_mode: service:nats-X`，`cap_add: [NET_ADMIN, NET_RAW]`），与对应 NATS 容器共享网络命名空间，提供 `tc` 等工具；镜像固定版本，仅用于一次性本地测试。
- **配置**：`model.Config.ClusterNetContainers` 与 CLI `--cluster-net-containers`（顺序与 `--cluster-urls` 对应）。仅 `cluster-network-faults` 允许并要求至少两个 sidecar 且长度与 URLs 一致；其他场景（含 `cluster-faults`/`cluster-smoke`）携带该参数会被拒绝；场景仍拒绝非空 `--faults`/`--frame-faults`。
- **场景流程**（默认 `duration=10s`、`workers=1`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`）：
  1. 基线：replicated service queue group 在 primary（node1）与 replica（node2）两节点间分布。
  2. **节点网络分区**：通过 `docker inspect` 从 sidecar 的 `HostConfig.NetworkMode` 解析其后端 NATS 容器 ID、Docker 网络与 DNS aliases，执行 `docker network disconnect -f <network> <container>` 隔离 node-2（routes 与 client 端口同时不可达），记录 `route-partition` 故障窗口（oracle strict 新增 `route-partition` 允许 `unavailable`/`deadline_exceeded`/`data_loss`，`ConnectionLossFaultKind` 包含该类型）。使用只连 node-1 的独立客户端发起 4 次 replicated 调用（单次超时 800ms）：允许成功或干净传输错误（NATS queue group 可能仍选中尚未判定下线的远端订阅导致 `deadline_exceeded`，不得 hang/panic）；断言 replica metrics 增量为 0 且 primary 增量等于成功次数；同时 non-replicated 调用仍成功。随后 `docker network connect`（带原 aliases）恢复网络，等待全部连接重连，replicated 调用重新由双方分担。实现选择节点级网络隔离而非仅过滤 6222：NATS 路由使用双栈套接字且已建立连接在仅丢包/拒绝新包时不会立即拆除，隔离期间远端 queue 订阅会短暂滞留。
  3. **集群 netem**：对三个 sidecar 共享网络命名空间的 `eth0` 执行 `tc qdisc replace ... root netem delay 80ms 10ms loss 2%`；断言 unary 与 server-stream 调用成功且 unary 耗时明显增加（实跑约 330ms）；删除 qdisc 后 unary 恢复低延迟（实跑约 2ms）。区间记录为 `proxy-delay` 故障窗口（target `cluster:netem`）。
  每次断言写 `load/cluster-check` 与合成 `MicroCheck`；defer 在异常路径清理 tc qdisc 并尽力恢复被断开的网络。
- **边界**：仅覆盖节点级网络隔离与三节点全量 netem；未实现仅 route 端口选择性过滤、单链路定向 netem、reload、lame-duck、ACL/auth、TLS、leaf/gateway、跨机 WAN、长时 soak。必须指向本地一次性 Docker 容器，不得用于 `sys.dev`/`veas.dev` 等共享环境。未修改 `connectnats-go` 线协议/API/默认值。

**证据**（Windows Docker Engine 29.10.2 linux/amd64，Go 1.28rc1，`nats:2.15.4` + `nicolaka/netshoot:v0.13` 三节点）：`gofmt`（改动 Go 文件）、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；实跑 `cluster-network-faults --seed 1`（3 URLs + 3 sidecars）：40 calls（38 ok + 2 预期传输错误），5 项 `cluster-check` 全部通过（分区期间 `successes=2 clean_failures=2 primary_delta=2 replica_delta=0`，恢复后 `primary_delta=7 replica_delta=11`；netem 期间 unary/stream 约 330/332ms，清理后约 2.4ms），2 个故障窗口（`route-partition` 约 4.5s、netem 约 1.35s），handlers 40/40，strict/lenient PASS、known-boundaries=0；`--seed 2` 40 calls PASS；`go run -race` 40 calls PASS。验证后已 `docker compose down -v` 清理。

## ADR-CL-033 `cluster-faults` 增加 lame-duck（SIGUSR2）阶段（#25 续）

**状态**：已采纳

在 `cluster-faults` 的 replica kill、replica 优雅 stop、primary 优雅 stop 基础上增加第 4 个故障阶段（原 primary 阶段顺延为第 4）：对 replica 节点容器发送 `docker kill --signal=USR2`，NATS `nats-2.conf` 显式配置 `lame_duck_grace_period: 500ms` 与 `lame_duck_duration: 30s`（最小 30s）。场景断言容器日志出现 `Entering lame duck mode`、replica 退出后 primary 继续服务 replicated 与 non-replicated 调用、重启 replica 后重新加入 queue group；区间记录为 `nats-stop` 故障窗口（target `cluster:<replica container>`）。`cluster-faults` 共 5 个阶段/9 项 `cluster-check`/4 个故障窗口。

**证据**（Windows Docker Engine 29.10.2 linux/amd64，Go 1.28rc1，`nats:2.15.4` 3 节点）：`gofmt`、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`cluster-faults --seed 1` 122 calls（119 ok + 3 预期 `unavailable`），9 项检查全部通过，4 个故障窗口（replica kill/stop/lame-duck、primary stop），handlers 119/119，strict/lenient PASS、known-boundaries=0；`--seed 2` 122 calls PASS；`go run -race` 122 calls PASS（约 36–38s/次）。验证后已 `docker compose down -v` 清理。

## ADR-CL-034 `cluster-reload` SIGHUP 配置重载场景（#25 续）

**状态**：已采纳

新增 `cluster-reload` 场景，验证 Docker 集群节点通过宿主机挂载的 `nats.conf` 编辑 + `docker kill --signal=HUP` 的运行时重载：新增 `model.Config.ClusterConfigs` 与 `--cluster-configs`（与 `--cluster-urls`/`--cluster-containers` 等长，仅 `cluster-reload` 使用）；场景默认 `duration=10s`、`workers=1`、`services=5`、`call_timeout=8s`、`settle=1s`、`FaultSet=[]`，拒绝非空 `--faults`/`--frame-faults`。流程：pinned node-1 客户端 96 KiB unary 基线成功 → 向 `nats-1.conf` 追加 `max_payload: 65536` 并 SIGHUP，断言日志出现 `Reloaded ... max_payload = 65536`、32 字节调用成功、96 KiB 调用以传输/资源错误拒绝（实测 NATS 关闭超限连接，返回 `unavailable: NATS connection closed`，记录 `max-payload` 故障窗口，oracle strict 允许 `resource_exhausted`/`unavailable`/`deadline_exceeded`/`data_loss`）→ 恢复原配置并 SIGHUP，新建 pinned 客户端验证 96 KiB 调用重新成功。defer 在异常路径恢复原配置并重载。

**证据**（Windows Docker Engine 29.10.2 linux/amd64，Go 1.28rc1，`nats:2.15.4` 3 节点）：`gofmt`、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 通过；`cluster-reload --seed 1` 4 calls（3 ok + 1 预期 max-payload 拒绝），3 项检查全部通过，1 个 `max-payload` 窗口，handlers 3/3，strict/lenient PASS、known-boundaries=0；`--seed 2` 与 `go run -race` 均 4 calls PASS；配置文件验证后恢复原内容，容器已 `docker compose down -v` 清理。

## ADR-CL-035 `cluster-auth` ACL/认证动态重载场景（#25 续）

**状态**：已采纳

`deploy/docker/nats-1.conf` 增加 `no_auth_user: harness`（harness 连接不被认证阻断，保持数据面/代理测试不变）与 `limited` 用户（`secret1`，仅允许 publish `connect.rpc.svc01.>`、subscribe `_INBOX.>`）。新增 `cluster-auth` 场景（复用 `--cluster-urls`/`--cluster-containers`/`--cluster-configs`）：验证初始 limited 权限允许 svc01、拒绝 svc02（nats 权限违规错误）；SIGHUP 重载把 publish 权限改为 svc02 后新连接允许 svc02、拒绝 svc01；再重载密码 `secret1 -> secret2` 后旧密码连接失败、新密码连接成功；恢复原始配置并重载后原密码/权限恢复且 harness 数据面调用仍成功。异常 defer 恢复原配置并重载。未修改 connectnats 线协议/API/默认值。

**证据**：Docker 3 节点 `nats:2.15.4` 实跑 `cluster-auth --seed 1`：4 项检查全部通过（limited-user-permissions、reload-publish-permissions、reload-password-rotation、restore-original-auth），1 次数据面调用成功，handlers 1/1，strict/lenient PASS；`--seed 2` 与 `go run -race` 通过；`gofmt`、`go vet ./...`、`go test ./...`、`go test -race ./...` 通过；配置文件恢复原内容，容器已清理。

## ADR-CL-036 TLS 集群与 leafnode 场景（#26 续）

**状态**：已采纳

新增 `deploy/docker/docker-compose.tls-leaf.yml`、`nats-{1,2,3}-tls.conf`、`nats-leaf.conf` 与 `gen-certs.ps1`：脚本用 openssl 在已 gitignore 的 `deploy/docker/certs/` 生成测试 CA/服务器证书（SAN 含 nats-1/2/3/leaf/localhost/127.0.0.1），hub 三节点客户端/路由/leafnode 监听均启用 TLS，leaf 容器通过 TLS 连接三 hub leafnode。新增 `Config.ClusterCA`/`--cluster-ca` 与 `cluster-tls-leaf` 场景（要求 4 个 `tls://` URL：3 hub + 1 leaf 与 CA）。`connectNatsURLs` 在设置 CA 时追加 `nats.RootCAs`；`setupCluster` 以 TLS 建立 client/monitor/mount 连接并运行 micro checks。场景加载阶段在 leafnode 上挂载独有服务 `/leaf/LeafEcho`（side `server:leaf#g1`），用 pinned hub 客户端调用 8 次验证经 leafnode 到达 leaf 服务且 leaf metrics 增量=8；再用仅连 leaf 的客户端调用 hub service0 8 次验证反向路由；同时验证 `$SRV.PING` 经 TLS monitor 正常。未实现 gateway（独立两 cluster 互联）故障/拓扑场景，仅 leafnode；未修改 connectnats 线协议/API/默认值。

**证据**：Docker 3 hub + 1 leaf `nats:2.15.4` TLS 集群实跑 `cluster-tls-leaf --seed 1`：16 calls 全部 ok，3 项 cluster-check 通过（leaf_delta=8、leaf-client-to-hub、$SRV.PING），handlers 16/16，strict/lenient PASS；`--seed 2` 与 `go run -race` 均 16 calls PASS；`gofmt`、`go vet ./...`、`go test ./...`、`go test -race ./...` 通过；验证后 `docker compose -f deploy/docker/docker-compose.tls-leaf.yml down -v` 清理。

## ADR-CL-037 双集群 gateway 场景（#26 续）

**状态**：已采纳

新增 `deploy/docker/docker-compose.gateway.yml` 与 `nats-{a1,a2,b1,b2}.conf`：两个独立 NATS cluster（A/B，各 2 节点，independent route name）通过 gateway（listen 7222）互联，宿主端口 `34222-34225`、a1 monitoring `38222`。新增 `cluster-gateway` 场景（要求至少 4 个 `--cluster-urls`：前两个 A 集群、后两个 B 集群；拒绝 faults/frame-faults 及其他 cluster 专属参数）。场景在 B1 挂载独有服务 `/gw/GwEcho`（side `server:gateway#g1`）：pinned A1 客户端调用 8 次经 gateway 到达 B1（`gw_delta==8`）；pinned B1 客户端调用 8 次 A 集群 primary service0（`primary_delta==8`）；验证 `$SRV.PING` 通过 gateway 连接的 monitor 正常应答。未修改 connectnats 线协议/API/默认值。

**证据**：Docker 2×2 `nats:2.15.4` gateway 拓扑实跑 `cluster-gateway --seed 1`：16 calls 全部 ok，3 项 cluster-check 通过（gw_delta=8、primary_delta=8、$SRV.PING），handlers 16/16，strict/lenient PASS；`--seed 2` 与 `go run -race` 均 16 calls PASS；`gofmt`、`go vet ./...`、`go test ./...`、`go test -race ./...` 通过；验证后 `docker compose -f deploy/docker/docker-compose.gateway.yml down -v` 清理。

## ADR-CL-038 `cluster-gateway-faults` gateway 节点故障 failover（#26 续）

**状态**：已采纳

新增 `cluster-gateway-faults` 场景（要求 4 个 gateway `--cluster-urls` 与对应 `--cluster-containers`，拒绝 faults/frame-faults）：在 B 集群 b1/b2 上同时挂载相同 `/gw/GwEcho` queue-group 服务（side `server:gateway#b1/b2`）；A1 pinned 客户端 16 次调用验证 B1/B2 双方分担；`docker kill` B1 后 8 次调用全部由 B2 接管且 B1 delta=0；`docker start` B1 后外部连接重连、双方重新分担并验证 `$SRV.PING` 仍可达；区间记录为 `nats-kill` 故障窗口。本地 Docker 2×2 `nats:2.15.4` 实跑 seed1/seed2/race 均 40 calls PASS，4 项检查全过（baseline 6/10、failover 0/8、recovery 9/7、micro discovery），handlers 通过，验证后清理容器。

## ADR-CL-039 `repro/reconnectpending` 客户端重连与在途 queue-group 请求语义用例

**状态**：已采纳

`repro/reconnectpending/repro_test.go`（`CHAOSLAB_REPRO=1` 门控）补充两个确定性用例，固定“客户端处理中重连”的语义：1) 请求已投递到某个 queue-group handler 且 handler 阻塞时通过 loopback 代理断开并恢复客户端连接，恢复后 handler 返回响应可从重订阅的 response inbox 到达，调用成功且 handler 总执行次数为 1（不重新平衡到另一成员、不重复）；2) 代理保持断开时 handler 返回响应，响应在无订阅期间丢失，调用最终以 `deadline_exceeded` 结束，handler 仍只执行 1 次（core NATS at-most-once，不重投、不重平衡）。该用例不引入 finding，仅作为重连语义回归。

## ADR-CL-040 `repro/resourceperception` 连接关闭/重连与服务端错误清理的双向感知用例

**状态**：已采纳

`repro/resourceperception/repro_test.go`（`CHAOSLAB_REPRO=1`）补充 4 个确定性用例，验证客户端动作→服务端感知与服务端错误/回收→客户端感知：
1. `TestClientTransportCloseCancelsServerHandler`：客户端 `Transport.Close` 在活跃 server-stream 上发送 cancel，服务端 handler ctx 收到 `context.Canceled`，两侧 `StreamTracker` 归零；新客户端随后 unary 调用成功。
2. `TestClientConnectionLossObservedByServerKeepalive`：直接关闭底层 `nats.Conn`（无法送 cancel），服务端通过 80ms/240ms keepalive 超时感知连接丢失并取消 handler，`context.Canceled` 且两侧流资源归零。
3. `TestClientReconnectPreservesActiveServerStream`：代理切断并快速恢复客户端连接（不丢帧）时服务端 handler 不被取消，当前流继续发送 second 帧、客户端收到 `io.EOF`，两侧资源归零。
4. `TestServerErrorAndCleanupReachesClient`：服务端 handler 发送首条消息后返回 `InvalidArgument` 错误，客户端收到相同错误码与文案，两侧 `StreamTracker` 立即归零；同一 Transport 后续 unary 成功（资源可复用）。

**证据**：`CHAOSLAB_REPRO=1 go test ./repro/resourceperception -v -count=1` 4/4 PASS（约 0.6s）；`-race` PASS；`go vet ./...`、`go test ./...` 通过。不修改被测库，不新增 finding。

## ADR-CL-041 定向链路 netem/带宽与 TLS leafnode 故障场景（#15/#24 续）

**状态**：已采纳

- **`cluster-link-faults`**：通过 `chaoslab-net-2` sidecar 对 node-2 网络命名空间 `eth0` 施加定向链路故障：在 node-2 挂载独有 `/gw/GwEcho` 服务（side `server:link#node2`），node-1 pinned 客户端调用跨越 node-2 链路。基线平均约 0.9ms；`tc netem delay 60ms 10ms loss 2% reorder 10%` 下 8 次调用全部成功且平均约 116ms；删除 qdisc 后恢复约 1.3ms；`tc tbf rate 128kbit burst 32kb latency 200ms` 下 16 KiB 请求成功且平均约 1310ms。记录 `proxy-delay`/`proxy-bandwidth` 故障窗口；当时为整节点接口级定向故障，后续由 ADR-CL-062 的 netns 实验与 ADR-CL-063 的 Docker sidecar 扩展补齐仅 route 端口过滤。
- **`cluster-leaf-faults`**：复用 TLS 3 hub + leaf 拓扑（4 个 `tls://` URL、`--cluster-ca`、4 个容器名），在 leaf 挂载 `/gw/GwEcho`（side `server:leaf-fault#g1`）；hub pinned 客户端基线 8 次成功且 leaf delta=8；`docker kill` leaf 容器后 leaf-only 调用返回预期 `unavailable` 3 次、hub service0 调用仍成功；`docker start` 后 leaf 连接重连并恢复 8 次成功（leaf delta=8），`$SRV.PING` 正常；区间记录为 `nats-kill` 窗口。
- 边界：跨主机 WAN、TLS gateway/mTLS 与证书轮换仍未实现；仅本地一次性容器。

**证据**：Docker `nats:2.15.4` 实跑 `cluster-link-faults --seed 1` 18 calls PASS（seed2 18 calls PASS）；`cluster-leaf-faults --seed 1` 20 calls PASS（seed2 20 calls PASS）；`gofmt`、`go vet ./...`、`go test ./...`、`go test -race ./...` 通过；验证后清理容器。

## ADR-CL-042 `soak` 周期混合负载、故障循环与资源漂移采样场景（#26 基础）

**状态**：已采纳

新增 `soak` 场景（默认 `duration=30s`、`workers=4`、`services=5`、`call_timeout=8s`、`settle=1s`、拒绝非空 `--faults`/`--frame-faults`）。负载使用混合 unary/client-stream/server-stream/bidi worker 持续运行；按 `duration/5`（1–10s）周期轮换 4 类故障：`proxy-delay` 400ms、`client-restart` 300ms、`service-shutdown` 400ms、`proxy-flap` 350ms，均记录标准故障窗口并继续由双 oracle 按允许码校验。每个周期采样 `soakSample`（时间、offset、goroutines、heap_alloc、live_streams、handlers_active、ledger_rows、cycle/fault）写入 `load/soak-sample` 事件和 `soak-samples.json`；结束时停止 worker、等待静默、采样 final 并执行 unary/stream/replicated recovery 调用（失败合成 `MicroCheck`）。Windows 实跑 `--duration 5s` 1328 calls，5 个故障窗口，handlers 1119/1119，strict/lenient PASS。真正长时 30m/2h soak 与 Linux/WSL 复跑仍未执行，Windows 短跑仅作调试；`#26` 长时验收尚未关闭。未修改被测库。

## ADR-CL-043 Linux/WSL heavy 稳定性修复：最终排空、握手帧边界与 max_payload 连接重建

**状态**：已采纳

Linux/WSL 复跑 `heavy --duration 30s` 时暴露三类非被测库缺陷问题，均已修复：

- **最终 micro STATS 与 late metrics 观察窗口竞态（harness）**：原 `final` 阶段先发 `$SRV.STATS` 再 `waitQuiescent` 并拍 `metrics-late`。在连接丢失窗口内 `open` 已送达但 `ready` 丢失的流，客户端按 `protocol.md` §10.5 宽限期结束后不再发送 cancel，服务端流保持到客户端声明的 `CallTimeout`（30s）才结束；若流在 STATS 与 late 快照之间结束，oracle 报 STATS requests 比 metrics ended 少 1（`micro-metrics-mismatch`），并非 connectnats 计数器错误。修复：抽取 `finishFinalPhase` 供通用流程、`flow-common`、`late-frame`、`opening-cancel` 共用；最终 micro checks 之前先 `waitQuiescent(drainWindow + CallTimeout)` 排空残留流，再运行 micro checks 并记录 `metrics-late`；`quiesce-timeout` 事件新增 `streams` 明细（side/procedure/stream_id/ready/started_at/age_ms）。
- **`max-payload` 降级窗口下 nats.go 永久关闭连接（harness）**：降级到 65536 期间，已排队/在飞的 >64 KiB 帧在重连后仍可能被 nats.go flush，NATS server 返回 `-ERR 'Maximum Payload Violation'` 并断开；nats.go 将该未知 `-ERR` 视为致命错误并永久 close（不重连）。`degradeMaxPayload` 不再在降级窗口等待连接重连（用 `waitConnectedOrClosed(500ms)` 等待探测；窗口按 `active` 结束），恢复 8 MiB 基线后调用 `repairClosedConnections`：重建被永久关闭的 client NATS 连接+Transport、mount 连接（Shutdown 旧 mount，新连接上以新 generation 重新 `Mount` 更新 micro 身份）、monitor 连接，再 `waitConnected(5s)`；记录 `load/connection-repair` 与 `mount-shutdown` 事件。`heavy-wsl-race-par2` 实测触发 client repair 后继续运行通过。
- **连接丢失下 `ready` 丢失而后续帧被缓冲重投（known-boundary）**：NATS 重启/断链时 server 先发布的 `ready` 可能丢失，随后发送的 `msg`/`headers` 被 nats.go pending buffer 在重连后投递，客户端按 `protocol.md` §12.1 报 `internal: frame msg before ready`（或 `headers before ready`）。这是 core NATS at-most-once + nats.go 透明重连的边界，不是服务端乱序缺陷。
- **连接丢失下 client-streaming 响应消息丢失（known-boundary）**：client-streaming 调用的唯一响应 `msg` 在断链中丢失而带 trailer 的成功 `end` 帧到达时，客户端按 `protocol.md` §10.3 报 `unimplemented: unary stream has zero messages`。oracle 新增 `classifyFrameLoss`：仅当调用与连接丢失故障窗口重叠（含 3s 宽限）且满足下列精确条件时记录 known-boundary 而不计入 strict/lenient：`internal`+`frame msg before ready`/`frame headers before ready` → `connection-loss-handshake-frame`；`unimplemented`+`unary stream has zero messages`+`shape=client` → `connection-loss-response-frame`。其他 `internal`、其他 shape 的零消息错误、窗口外握手/响应帧错误仍按 `error-code-not-allowed` 失败。附 oracle 单测。

**证据**（Linux/WSL Ubuntu，Go 1.27.3 linux/amd64，外部 `nats-server` v2.15.4）：修复前 `heavy --duration 30s --seed 1` 出现 1 次 `micro-metrics-mismatch`（`svc04` STATS 1090 vs metrics 1091），重跑 PASS；修复后 `heavy --duration 30s` 非 race 多次 PASS（seed1 21083/20420/19378 calls、seed2 20346、seed3 24299、workers=300 27430/23138）；`-race` `heavy --duration 30s` 多次 PASS（seed1 4713、seed2 9972、seed3 6148 含 1 条 `connection-loss-handshake-frame` known-boundary、seed4 3310；`duration=10s` seed1 2522）。`-race` 并发双跑中 `heavy-race-par2` 实测触发 client `connection-repair` 且 max-payload 窗口正常结束后因未归类的握手帧 FAIL（随后补 `classifyFrameLoss`）；`heavy-race-par4` 实测触发 mount `connection-repair`（side `server:primary#g3`）并 PASS。修复前 Linux/WSL `soak --duration 60s --seed 1` 19348 calls PASS（8 采样点，handlers 19153/19153）；修复后 `-race` `soak --duration 30s --seed 1` 9019 calls PASS（此前一次因 client-stream 响应帧丢失报 `unimplemented`，补 `connection-loss-response-frame` 后重跑 PASS）。`go vet ./...`、`go test ./...`、`go test -race ./...` 在 Windows 与 Linux/WSL 均通过。未修改 `connectnats-go` 线协议、API 或默认值。

## ADR-CL-044 `cluster-tls-gateway`：mTLS 双集群 gateway 场景（#24/#25 续）

**状态**：已采纳

新增 `cluster-tls-gateway` 场景与 `deploy/docker/docker-compose.tls-gateway.yml`（4 个 `nats:2.15.4` 节点 `chaoslab-tls-gw-a1/a2/b1/b2`，端口 44222–44225，A1 monitoring 48222）。`nats-{a1,a2,b1,b2}-tls.conf` 对客户端监听、cluster route 和 gateway 均启用 TLS：客户端监听 `verify: true` 要求客户端证书，cluster/gateway 使用 CA 校验对端证书；`gen-certs.ps1` 的 SAN 扩展为 `nats-1/2/3/leaf/a1/a2/b1/b2/localhost/127.0.0.1` 并生成 `client.crt`/`client.key`（`extendedKeyUsage=clientAuth`，均位于 gitignore 的 `certs/`）。

- `model.Config` 新增 `ClusterCert`/`ClusterKey` 与 CLI `--cluster-cert`/`--cluster-key`；`connectNatsURLs` 在提供时追加 `nats.ClientCert`。仅 `cluster-tls-gateway` 接受证书参数且必须同时提供 `--cluster-ca`、`--cluster-cert`、`--cluster-key` 与至少 4 个 `tls://` URL。
- 场景流程：先用仅配置 `RootCAs`、不带客户端证书的裸 `nats.Connect` 验证 mTLS 监听拒绝连接（本机实跑错误 `remote error: tls: certificate required`）；随后以 mTLS 连接在 B1 挂载 `/gw/GwEcho`（side `server:gateway#g1`），A1 pinned 客户端调用 8 次验证 `gw_delta=8`，B1 pinned 客户端调用 A 主服务 8 次验证 `primary_delta=8`，并通过 monitor 验证 `$SRV.PING` 与最终 micro STATS/metrics 对账。
- 边界：证书轮换、跨主机 WAN、仅 route 端口过滤仍未实现；验证仅使用本地一次性容器与 dev 证书。

**证据**（Windows 主机 Docker Engine 29.10.2 linux/amd64，`nats:2.15.4`）：`pwsh -File deploy/docker/gen-certs.ps1` 生成 CA/server/client 证书；`docker compose -f deploy/docker/docker-compose.tls-gateway.yml up -d` 四容器 Up 且 route/gateway 日志显示 TLS 出站连接注册；`cluster-tls-gateway --seed 1` 与 `--seed 2` 各 16 calls 全部 ok，四项 `cluster-check` 通过（`mtls-client-certificate-required`、`gateway-a-to-b-service` `gw_delta=8`、`gateway-b-to-a-service` `primary_delta=8`、`gateway-micro-discovery`），strict/lenient PASS、known-boundaries=0；`gofmt`（改动文件）、`go vet ./...`、`go test ./... -count=1`、`go test -race ./... -count=1` 通过；验证后 `docker compose ... down -v` 清理。

## ADR-CL-045 `soak` 资源漂移采样扩展与 proxy milestone 释放（#26 续）

**状态**：已采纳

- **`soak` 采样扩展**：`soakSample` 新增 `fds`/`fds_known`（通过新增 `resource.FileDescriptors()` 读取 `/proc/self/fd`）、`nats_connections`、`nats_subscriptions`（汇总 `connectedConns()` 的 `NumSubscriptions()`）。baseline 与 final 采样先 `runtime.GC()`，循环中的周期采样不强制 GC；recovery 调用完成并 `waitQuiescent` 后再拍 final 样本并写 `soak-samples.json`。新增 `load/soak-resource-drift` 断言：final 无活动流/handler，goroutine 不超过 baseline+32、fd（已知时）不超过 baseline+16、NATS 连接与订阅不超过 baseline。`soak` 运行期 heap 样本会包含 harness 内存中的调用账本，最终 oracle 资源判定在释放账本后进行。
- **长跑 harness 内存释放**：Linux/WSL 默认 5m `heavy --seed 1`（提交 `4ff4631`）共 225780 calls（185310 ok + 40470 error），13 个故障窗口、handlers 201541/201541、lenient PASS、known-boundaries=0，但 strict 报 `heap-growth`：teardown 后 heap=76,782,760 bytes vs baseline=708,000（超过 64 MiB slack）。`heap.pprof` 显示 55.17 MB 来自 `fault.(*Proxy).recordMilestone`（每个 stream 的 milestone 表在 oracle 消费后仍被 `r.proxy` 保留），另有 5.02 MB 归属 `connectFieldsFromHeaders` 的 stream 字符串。修复：`Proxy.ClearMilestones()` 清空 milestone 表，`Runner.releaseRunState` 在 oracle/cancelChecks 完成后调用并清除 milestone handler；`TestProxyMilestoneHandlerAndFilters` 增加清理断言。该问题是 harness 保留状态，不是 connectnats 泄漏。
- **证据**：Linux/WSL `soak --seed 1 --duration 30s` 9695 calls strict/lenient PASS、known-boundaries=0；`soak-samples.json` 7 个样本，baseline→final：goroutines 52→44、fds 26→26（known=true）、NATS 连接 4→4、订阅 19→19、live=0、handlers=0；`soak-recovery` 与 `soak-resource-drift` 均通过。`gofmt`、`go vet ./...`、`go test ./...` 通过。修复后的 5m `heavy` 多 seed 复跑在后续证据记录；本轮未修改 connectnats 线协议/API/默认值。

## ADR-CL-046 本地 Docker 集群 NATS 版本覆盖：`NATS_IMAGE` 可配置（#25 续）

**状态**：已采纳

- 四个本地 compose 文件（`docker-compose.yml`、`docker-compose.tls-leaf.yml`、`docker-compose.gateway.yml`、`docker-compose.tls-gateway.yml`）的 NATS 镜像改为 `${NATS_IMAGE:-nats:2.15.4}`，默认行为不变；`deploy/docker/README.md` 记录 PowerShell 覆盖与清理命令。
- 版本矩阵实跑（Windows Docker Engine 29.10.2 linux/amd64，本地可用镜像）：
  - `nats:2.11.17-alpine`：`cluster-smoke --seed 1` 72 calls PASS（summary `nats_version=2.11.17`）；`cluster-tls-leaf --seed 1` 16 calls PASS；两者 strict/lenient 0、known-boundaries=0，验证后 `docker compose ... down -v` 清理。
  - `nats:2.15.4` 为默认镜像，此前 ADR-CL-030～044 的集群/网络/重载/ACL/TLS/leaf/gateway/mTLS 场景与故障场景均在该版本实跑。
- 边界：未下载/未验证其他 NATS 版本（例如 2.10/2.12/2.14），端口/route/gateway 在更老版本上的配置差异、进程 CPU/内存/fd 限制矩阵仍未执行；不修改 connectnats 线协议/API/默认值。

## ADR-CL-047 Linux/WSL 默认 5m `heavy` 多 seed 验证（#14/#4）

**状态**：已采纳

修复 ADR-CL-045 的 proxy milestone 内存保留后，在 Linux/WSL Ubuntu（Go 1.27.3 linux/amd64，外部 `nats-server` v2.15.4，main 含 PR #69/#70）串行执行默认 5 分钟 `heavy`：

- `heavy --seed 1`（未指定 duration/workers/services）：242229 calls（194615 ok + 47614 error），13 个默认故障窗口，handlers 212702/212702，strict=PASS 0、lenient=PASS 0、known-boundaries=1（`connection-loss-handshake-frame`，`proxy-flap` 窗口内 `/svc01/Echo`，属于 ADR-CL-043 精确归类）；teardown 后 heap 2,165,152 bytes vs baseline 713,800（增长 1.45 MB，远低于 64 MiB slack），goroutines 3→3，fds 12→12；wall 306.8s。
- `heavy --seed 2`：258408 calls（214204 ok + 44204 error），13 个故障窗口，handlers 234167/234167，strict/lenient 双 PASS、known-boundaries=0；heap 2,265,776 vs baseline 708,192（增长 1.56 MB），goroutines 3→3，fds 12→12；wall 305.5s。

结论：默认 5m `heavy` 在两个 seed 下稳定完成，无真实 call/oracle/resource finding；5m 首轮曾暴露的 harness 账本/milestone 内存保留已修复并复验。该证据同时覆盖 Linux 下真实 graceful `nats-stop`（13 故障包含 `nats-stop`，无 Windows warning）。30m soak 长跑仍在后续执行，未把短跑外推为长时浸泡结论。

## ADR-CL-048 Linux/WSL 30 分钟 `soak` 长跑与资源漂移记录（#26/#4）

**状态**：已采纳

Linux/WSL Ubuntu（Go 1.27.3 linux/amd64，外部 `nats-server` v2.15.4）执行 `soak --seed 1 --duration 30m`（main 含 PR #69/#70）：

- **负载与故障轮换**：583,264 calls（574,887 ok + 8,377 error），180 个周期故障窗口（`proxy-delay`/`client-restart`/`service-shutdown`/`proxy-flap` 各 45 个）；handlers 574,963/574,963（全部退出），strict=PASS 0、lenient=PASS 0、known-boundaries=0；wall 1803.7s。
- **采样**：`soak-samples.json` 共 182 个样本（baseline + 180 cycle + final）；周期内 goroutines 44..75、fds 22..42（client-restart 短时新旧连接并存，final 回到 26）、NATS 连接始终 4、订阅始终 19、live_streams 最大 8、handlers_active 最大 3、ledger_rows 0→583,264。
- **内存解释**：周期 heap 样本 1.4 MB..2.09 GB、final 样本 1.077 GB（GC 后）包含 harness 内存中保留的 58 万条调用账本/字符串，并非 connectnats 泄漏；`releaseRunState` 释放账本与 proxy milestone 后，oracle 最终资源快照 heap=1,852,784 bytes vs baseline=709,448（增长 1.14 MB，远低于 64 MiB slack），goroutines 3→3、fds 12→12。`soak-recovery` 与 `soak-resource-drift` 检查均通过。
- **边界**：2 小时及以上 soak 未执行；建议后续若需 2h+ 浸泡，可把调用账本改为流式落盘以降低 harness 峰值内存（当前 30m 峰值约 2.1 GB，属于 harness 已解释成本，不计 finding）。未修改 connectnats 线协议/API/默认值。

## ADR-CL-049 ACL/TLS 权限与证书校验失败映射及凭据脱敏探针（#25 续）

**状态**：已采纳

- **`cluster-auth` 负向探针**：`deploy/docker/nats-1.conf` 新增 `nosub` 用户（仅 publish `connect.rpc.svc01.>`、subscribe `other.>`）。场景新增两项检查：
  - `wrong-password-sanitized`：用错误密码连接 `limited`，必须失败，且错误文本与产物中不包含 `wrong-secret`/`secret1`/`secret2`（实跑 `events.jsonl`/`summary.json` grep 无命中，server 日志记录 authentication error）；
  - `denied-response-pool-permission`：`nosub` 连接后 `connectnats.NewTransport` 必须返回 `permission_denied`（实跑 `permission_denied: NATS denied the response inbox pool: nats: permissions violation ...`），验证订阅权限拒绝映射到正确 connect 错误码且不泄漏密码原文。
- **`cluster-tls-gateway` 负向探针**：在原有 `mtls-client-certificate-required` 之外新增 `mtls-untrusted-ca-rejected`：带客户端证书但不配置 `RootCAs` 的裸连接必须失败，实跑错误 `nats: tls error: tls: failed to verify certificate: x509: certificate signed by unknown authority`；持证 mTLS 双向调用与 micro 发现仍通过。
- **证据**：Docker `nats:2.15.4`，`cluster-auth --seed 1/--seed 2` 各 6 项 `cluster-check` 全通过、strict/lenient PASS（4 项原有检查 + 2 项新增；1 call recovery）；`cluster-tls-gateway --seed 1/--seed 2` 各 16 calls、5 项 `cluster-check` 全通过、strict/lenient PASS、known-boundaries=0；`gofmt`、`go test ./...` 通过；验证后容器均 `down -v` 清理。未修改 connectnats 线协议/API/默认值。
- **仍保留边界**：进程 CPU/内存/fd 资源限制矩阵、其他 NATS 版本（当前仅 2.15.4 与 2.11.17-alpine）、证书轮换、SIGTERM/SIGINT 平台专项与 2h+ soak 未完成。

## ADR-CL-050 `cluster-cert-rotation`：TLS 叶证书运行中轮换（#25 续）

**状态**：已采纳

新增 `cluster-cert-rotation` 场景（复用 `docker-compose.tls-gateway.yml` 与 4 个 `nats:2.15.4` 容器，4 个 `tls://` URL、`--cluster-ca`/`--cluster-cert`/`--cluster-key` 与 4 个 `--cluster-containers`，且 `ca.key` 位于 `--cluster-ca` 同目录）：场景在 B1 挂载 `/gw/GwEcho`，先完成 4 次 baseline gateway 调用；随后用 Go `crypto/x509` 以同一 CA 签发新的 server/client 叶证书覆盖宿主 `certs/`（不改变 CA），向 4 个容器发送 `SIGHUP` 重载。校验方式：

- `rotated-server-cert-active`：读取 NATS 明文 INFO 行后在原始 TCP 上执行 TLS 握手（NATS tls:// 先 INFO 再升级），要求 A1 与 B1 呈现的服务器证书序列号等于新签发序列号；
- `post-rotation-gateway-calls` / `post-rotation-reverse-calls`：使用新 client 证书新建 mTLS 客户端，A1->B1 gateway 调用 4 次与 B1->A1 主服务调用 4 次均成功且 metrics delta=4；
- `post-rotation-micro-discovery`：monitor 的 `$SRV.PING` 仍成功；
- defer 恢复原始 `ca.key`/server/client 文件并向 4 个容器发 SIGHUP，清理后宿主证书 hash 保持不变。

**证据**（Windows Docker Engine 29.10.2 linux/amd64，nats:2.15.4）：`cluster-cert-rotation --seed 1` 与 `--seed 2` 各 12 calls、5 项 `cluster-check` 全通过（新 server 序列号 `188065449398443899628305178487513183652` 在 A1/B1 生效），strict/lenient PASS、known-boundaries=0；`server.crt`/`client.crt` hash 在运行后恢复一致；`gofmt`、`go test ./...` 通过；验证后 `docker compose ... down -v` 清理。边界：同一 CA 下的叶证书轮换；CA 根证书轮换未实现（需要同步更新所有客户端 RootCAs 与节点配置）。未修改 connectnats 线协议/API/默认值。

## ADR-CL-051 扩展 NATS 版本矩阵与受限资源冒烟（#25 续）

**状态**：已采纳

- **版本矩阵扩展**：在 `NATS_IMAGE` 可覆盖基础上，除默认 `nats:2.15.4`（全场景）和 `nats:2.11.17-alpine`（cluster-smoke 72 calls、cluster-tls-leaf 16 calls）外，追加 `nats:2.10.22` Docker 镜像实跑：`cluster-smoke` 72 calls、`cluster-tls-leaf` 16 calls、`cluster-gateway` 16 calls、`cluster-tls-gateway` 16 calls、`cluster-cert-rotation` 12 calls 全部 strict/lenient PASS，known-boundaries=0；证书轮换后宿主证书 hash 恢复一致，验证后均 `down -v` 清理。
- **受限资源冒烟**：新增 `deploy/docker/docker-compose.resources.yml` 覆盖（3 个 NATS 节点 `mem_limit: 64m`、`cpus: 0.25`、`pids_limit: 64`、`nofile 1024/1024`）；`docker compose -f docker-compose.yml -f docker-compose.resources.yml up -d` 后 `docker inspect` 确认限制生效，`cluster-smoke --seed 1` 72 calls strict/lenient PASS。更深/更紧的资源边界（OOM、fd 耗尽、CPU 饥饿）未做矩阵。
- **边界**：未测试 2.9/2.12+ 等其他版本；CA 根证书轮换、跨机 WAN、route-port-only、SIGTERM/SIGINT 平台专项与 2h+ soak 仍按已知限制保留；不修改 connectnats 线协议/API/默认值。

## ADR-CL-052 最终验证矩阵索引与 issue 收口

**状态**：已采纳

新增 `docs/verification.md`，集中列出基础门禁、本地进程/5m heavy/30m soak、Docker 集群/网络/TLS/gateway/mTLS/叶证书轮换、NATS 2.10.22/2.11.17/2.15.4 版本矩阵、受限资源冒烟的复现命令与实测结果，以及明确未验证边界（跨机 WAN、route-port-only、CA 根轮换、更严格资源失败边界、SIGTERM/SIGINT 专项、其他 NATS 版本、2h+ soak）；README 增加指向该索引的链接。同步核对并关闭早期 epic #1/#2/#3 与 tracking #28（#4/#14/#15/#24/#25/#26 已在此前关闭），全部子 issue 已收口。未修改 connectnats 线协议/API/默认值。

## ADR-CL-053 调用账本流式评估（`--stream-ledger`）与 2h soak 基础

**状态**：已采纳

- `model.Config` 新增 `StreamLedger`（JSON `stream_ledger`）与 CLI `--stream-ledger`；`soak` 场景在 `ResolveConfig` 中默认启用。启用后 `Runner.appendCall` 只更新 outcome 计数，不再将 `CallRecord` 追加到内存 `r.calls`；`calls.jsonl` 仍由 `store.AppendCall` 逐行落盘。
- `oracle.EvaluateObservedStream(in, stream)` 与 `EvaluateObserved` 共享同一评估逻辑，区别仅在调用记录来源：流式读取 `calls.jsonl`，逐条执行 `evaluateCall`；只为 live streams、active handlers 与 cancel 调用保留少量记录用于边界归类；cancel 检查通过一次流式扫描构造 `CancelCheck`。`TestEvaluateObservedStreamMatchesSlice` 验证 slice 与流式路径输出完全一致。
- `Runner.Run` 在 `StreamLedger` 模式下用 `ledgerRows`/outcome map 生成 call 统计，不加载全量调用，最终 `releaseRunState` 仍释放 proxy milestones。
- **证据**：Linux/WSL `soak --seed 1 --duration 30s`（soak 默认 stream_ledger=true）9521 calls strict/lenient PASS、known-boundaries=0；`soak-samples.json` 7 样本，in-run heap 峰值 12,962,856 bytes（同规模内存账本约 23.8MB），goroutines 52→44、fds 26→26、NATS 连接 4/订阅 19 稳定；`soak-recovery` 与 `soak-resource-drift` 通过；`gofmt`、`go vet`、`go test ./...` 通过。2h soak 待执行并记录到后续 ADR；未修改 connectnats。

## ADR-CL-054 更严格进程资源失败矩阵与 SIGTERM/SIGINT 专项

**状态**：已采纳

- **受限资源矩阵**：新增 `deploy/docker/docker-compose.strict.yml`（`STRICT_MEM_LIMIT`、`STRICT_CPUS`、`STRICT_PIDS_LIMIT`、`STRICT_NOFILE` 环境变量，默认 32m/0.1/32/64），对 3 个 NATS 节点生效。实测（Docker Engine 29.10.2，nats:2.15.4，`cluster-smoke` seed1）：
  - 组合严格限制 32m/0.1CPU/32pids/64nofile：72 calls PASS；
  - 内存 6m（Docker 最小允许值，<6m 被 daemon 拒绝）、pids 8、nofile 32、CPU 0.01 各自 72 calls PASS（CPU 0.01 wall 4.9s vs 3.6s）；
  - pids 4：NATS 容器启动失败，Go runtime 线程创建崩溃（exit 2）；nofile 8/16：容器 init 失败 `too many open files`（runc/O CI）；
  - 6m 内存下 idle 与 smoke 均未触发 OOM kill，因此 OOM 失败语义仍未验证。
- **SIGTERM/SIGINT**：
  - `NatsProcess.Signal(os.Signal)` / `Wait` 新方法；Linux/WSL `TestNatsProcessSignalsGracefulExit` 分别对 SIGTERM 与 SIGINT 启动真实 nats-server 后发送信号，断言进程退出、端口不再监听、重复 Signal 返回错误（两子测试 PASS；Windows 跳过，平台不支持子进程信号投递）。
  - `cmd/chaos` 的 `signal.NotifyContext` 追加 `syscall.SIGTERM`；Linux/WSL 在 `soak --duration 30s` 运行 3s 后分别发送 SIGTERM 与 SIGINT：两例均 exit 0、写出完整 artifacts（summary/report/events 等）、`teardown-complete` 事件存在、summary 无 `run error`。
- **边界**：Windows 信号投递仍不支持（沿用 Kill fallback）；更重负载下的 OOM/CPU 饥饿失败语义、跨机 WAN、route-port-only、CA 根轮换、其他版本与 2h+ soak 未全部覆盖。

## ADR-CL-055 长跑内存真正有界：按需保留 serverEnded 与 proxy 生命周期状态

**状态**：已采纳

- 2h 流式账本 soak 首跑（PR #77，2186619 calls）strict/lenient PASS，但 `soak-samples.json` in-run heap 峰值仍达 2.94GB、final 样本 1.71GB（释放后 final heap 仅 2.84MB）。定位为两个未随账本流式化关闭的按流保留表：
  - `MetricsRecorder.serverEnded` 为每个 server stream 永久保存终态码；仅 `ExpectCancel` 场景需要 `ServerEndedCode`。`SetRetainServerEnded(false)` 在非 `opening-cancel`/`late-frame`/`cancel-loss`/`restart-opening` 场景禁用，`ServerEndedCode` 返回未找到。
  - `fault.Proxy.milestones` 与每连接 `connState` 的 stream maps 为所有流保留生命周期；仅需要 cancel milestone 或帧级规则（含 arm_at）的场景需要。新增 `Proxy.SetTrackLifecycle(bool)`（默认 true 保持测试兼容），在无 `FrameFaults` 且非帧级/取消场景禁用 `connState.enrich`/`recordMilestone`。
- **验证**：Linux/WSL `soak --seed 1 --duration 30s`（stream_ledger=true）9603 calls strict/lenient PASS；`soak-samples.json` in-run heap 峰值 2,263,720 bytes、final 样本 1,833,296 bytes（此前 12.96MB / 23.8MB），goroutines 52→44、fds 26→26、NATS 连接 4/订阅 19 稳定；`soak-recovery`/`soak-resource-drift` 通过；`go vet`、`go test ./...` 通过。2h 复跑在后续 ADR 记录。
- **边界**：为了正确性，取消/帧级场景仍保留这些表（运行时长有限）；无界流式账本的主要长跑场景 soak 已解除按流内存增长。未修改 connectnats。

## ADR-CL-056 2h 有界内存 soak 与 client-stream 尾部丢失边界

**状态**：已采纳

- **2h 有界内存 soak（Linux/WSL，main d592330）**：`soak --seed 1 --duration 2h`（stream_ledger=true，按需关闭 serverEnded/proxy lifecycle 保留）：2,329,504 calls（2,294,997 ok + 34,507 error），720 个故障窗口（4 类各 180），handlers 2,295,277/2,295,277，wall 7246.1s；722 个采样点，in-run heap 峰值 7,176,320 bytes（7.18MB）、final 样本 4,484,360 bytes（4.48MB），`soak-recovery`/`soak-resource-drift` 通过；teardown 后 oracle final heap 2,741,104 vs baseline 713,288（+2.03MB），goroutines 3→3，fds 12→12。对比首跑（PR #77）峰值 2.94GB，流式+按需保留将 2h 内存降到常数级。
- **发现并归类边界**：首评 strict/lenient 各报 1 条 `success-content-digest`：`load-compound-w03-c501997`（`/svc01/Collect`，client-stream）在 `proxy-flap` 窗口内成功返回，但响应摘要等于仅首条 payload（31 字节），而非 4 条拼接（49 字节）；服务端只收到 open 内嵌首条消息与 close-send，中间 3 条 `msg` 帧在断链窗口丢失。原因：core NATS at-most-once 且 `close-send` 无序号，尾部 `msg` 丢失时服务端看不到序号缺口，会按已收到的前缀正常应答。oracle 新增 `classifyClientStreamTailLoss`：仅当 `outcome=ok`、`shape=client`、消息计数匹配且 digest 不一致、并与连接丢失故障窗口重叠时，记录 known-boundary `connection-loss-client-stream-tail`（其他 shape/窗口外 digest 不一致仍失败）。用新 oracle 对现有 2h artifacts 重评：strict=0、lenient=0、known-boundaries=1（`/svc01/Collect` 该调用），附 oracle 单测。
- **边界**：这是 NATS at-most-once 在流尾部不可检测丢失的已知边界，属于协议 v1 不能静默修复的限制（用户若需 at-least-once 需 JetStream/幂等键）；未修改 connectnats。2h 以上 soak 未验证。

## ADR-CL-057 `cluster-cert-rotation` 扩展：CA 根证书轮换

**状态**：已采纳

- `cluster-cert-rotation` 在原有同 CA 叶证书轮换之后追加 CA 根轮换阶段：`issueDevCA` 生成全新自签 CA（24h），用新 CA 重签 server/client 证书并覆盖宿主 `ca.crt`/`ca.key`/`server.crt`/`server.key`/`client.crt`/`client.key`，向 4 个 gateway 容器发送 SIGHUP；备份扩展为包含 `ca.crt`，defer 恢复全部文件并 HUP，等待 A1/B1 恢复原服务器序列号后再退出 load 阶段（保证后续 final micro checks 使用原信任链）。
- 新增检查：
  - `ca-rotated-server-cert-active`：A1 与 B1 呈现新 CA 签发的新服务器序列号；
  - `old-ca-rejected`：使用备份旧 CA 与旧 client 证书的裸连接失败（TLS 校验/客户端证书拒绝）；
  - `post-ca-rotation-gateway-calls`：新 CA 下的 pinned A1 客户端经 gateway 调用 B1 `/gw/GwEcho` 4 次成功（`gw_delta=4`）；
  - `post-ca-rotation-micro-discovery`：新 monitor 连接（新 CA 校验）请求 `$SRV.PING` 成功。
- **证据**（Windows Docker Engine 29.10.2 linux/amd64，nats:2.15.4）：`cluster-cert-rotation --seed 1/--seed 2` 各 16 calls、9 项 `cluster-check` 全通过（原有 5 项 + 新增 4 项），strict/lenient PASS、known-boundaries=0；运行后 `ca.crt`/`server.crt`/`client.crt` hash 恢复一致；`gofmt`、`go vet`、`go test ./...` 通过；验证后 `docker compose ... down -v` 清理。未修改 connectnats。

## ADR-CL-058 NATS 版本矩阵扩展：2.9.25 与 2.12.15

**状态**：已采纳

- `nats:2.12.15`（Docker 实跑，seed1）：`cluster-smoke` 72 calls、`cluster-tls-leaf` 16、`cluster-gateway` 16、`cluster-tls-gateway` 16、`cluster-cert-rotation` 16 calls 全部 strict/lenient PASS，known-boundaries=0。
- `nats:2.9.25`（Docker 实跑，seed1）：`cluster-smoke` 72、`cluster-gateway` 16、`cluster-tls-gateway` 16、`cluster-cert-rotation` 16 calls 全部 PASS；`cluster-tls-leaf` FAIL（20 findings）：leaf 节点日志显示连接 3 个同集群 hub remote 时触发 `Loop detected for leafnode account="$G"`，属于 2.9 对同 cluster 多 remote leaf 拓扑的版本行为差异；未修改场景配置去规避，作为版本边界记录。
- 累计已验证版本：2.9.25、2.10.22、2.11.17-alpine、2.12.15、2.15.4；2.8/2.14 等其余版本未验证（NATS 跳号跳过 2.13，没有发布版本）。未修改 connectnats 线协议/API/默认值。

## ADR-CL-059 Linux/WSL 4 小时有界内存流式 soak

**状态**：已采纳

- Linux/WSL Ubuntu（Go 1.27.3 linux/amd64，外部 nats-server v2.15.4，main `3e7283b`）执行 `soak --seed 1 --duration 4h`（stream_ledger=true）：4,654,374 calls（4,585,972 ok + 68,402 error），1440 个故障窗口（`proxy-delay`/`client-restart`/`service-shutdown`/`proxy-flap` 各 360），handlers 4,586,473/4,586,473（全部退出），strict=PASS 0、lenient=PASS 0、known-boundaries=0，wall 14526.0s；`calls.jsonl` 3,848,533,321 bytes。
- 资源：`soak-samples.json` 1442 个样本（baseline + 1440 cycle + final）；in-run heap 1.43MB..11.51MB、final 样本 6.91MB，goroutines 41..76（final 44）、fds 14..31（final 26）、NATS 连接 4、订阅 19 全程不变，live_streams 最大 9、handlers_active 最大 4；`soak-recovery` 与 `soak-resource-drift` 通过。teardown 后 oracle final heap 4,038,816 vs baseline 706,384（+3.33MB），goroutines 3→3，fds 12→12。
- 结论：有界流式账本在 4h/465 万 calls 下保持常数级内存与稳定连接/订阅计数，无 finding；4h 以上更长浸泡未验证。未修改 connectnats。

## ADR-CL-060 进程级 fd 耗尽、netns/veth WAN 仿真与 NATS 2.8/2.14 版本矩阵

**状态**：已采纳

- **进程级 fd 耗尽**：新增 `deploy/docker/docker-compose.process-limits.yml`（需配合 `NATS_IMAGE=nats:2.15.4-alpine`，因默认 scratch 镜像无 `/bin/sh`）：容器内 `ulimit -n $NATS_PROC_NOFILE; exec nats-server -c ...` 在容器 init 之后降低 NATS 进程 fd 上限。实测：16 时容器可启动，但 NATS 日志 `accept tcp [::]:6222: accept4: too many open files`，`cluster-smoke` 连接超时失败（exit 2）；24 时 72 calls PASS；32 可正常启动。与 compose 容器级 nofile 8/16 init 失败形成区分（ADR-CL-054）。
- **netns/veth WAN 仿真**：新增 `deploy/wsl/netns-wan.sh`，在非特权 `unshare -rnm` 用户/挂载/网络命名空间中创建 `wan-s1/s2/s3` 三个 NATS 节点和 `wan-c` 客户端命名空间、bridge + veth + `tc netem delay 20ms 5ms loss 0%`（每宿主 egress，约 40ms RTT）；启动三节点 cluster 后在 `wan-c` 运行 `cluster-smoke --seed 1`：72 calls PASS、strict/lenient PASS、known-boundaries=0、wall 14.8s，平均调用 127.5ms（min 68.2ms / max 363.6ms），事件记录节点名 wan-s1/wan-s2/wan-s3；脚本支持 `WAN_DELAY`/`WAN_JITTER`/`WAN_LOSS` 覆盖。这是本地 netns 仿真，不是物理跨主机 WAN。
- **版本矩阵扩展**：`nats:2.14.11` 五场景（smoke 72 / TLS leaf 16 / gateway 16 / TLS gateway 16 / cert-rotation 16）全部 PASS；`nats:2.8.4` 四场景（TLS leaf 16 / gateway 16 / TLS gateway 16 / cert-rotation 16）PASS，`cluster-smoke` 因 `nats-2.conf` 的 `lame_duck_grace_period: 500ms` duration 后缀在 2.8 解析失败告警（版本/配置边界）。NATS 跳号跳过 2.13，没有发布版本。
- **证据**：`gofmt`、`go test ./...` 通过；Docker/WSL 验证后容器与 netns 清理。

## ADR-CL-061 6MB 内存限制下的 NATS OOM kill 与恢复

**状态**：已采纳

- 新增 `deploy/docker/oom_flood.go`（`//go:build ignore` 测试 helper）：建立 raw TCP NATS 订阅者仅发送 `SUB foo 1` 后停止读取，再由第二个连接持续发布 64KiB `PUB`，把消息积压到 nats-1 的 6MB cgroup 内存上限。
- 实测（`STRICT_MEM_LIMIT=6m` + `docker-compose.strict.yml`）：发布约 427 条后写超时，`docker inspect chaoslab-nats-1` 输出 `OOMKilled=true exit=137`；`docker start chaoslab-nats-1` 后等待就绪，`cluster-smoke --seed 1` 72 calls 重新 PASS（strict/lenient PASS、known-boundaries=0）。验证后 `down -v` 清理。
- 边界：仅验证 6MB 内存下限的 OOM kill/重启恢复；更极端 CPU 配额失败语义仍只测到 0.01 CPU 正常路径，未验证。

## ADR-CL-062 跨版本 headers/max_payload 探针、netns route 端口过滤、recheck 与 client-stream 尾部回归

**状态**：已采纳

- **跨版本 `headers`/`max_payload` 探针**：新增 `cmd/versionprobe` 与 `deploy/docker/version-matrix.ps1`，复用三节点 compose 集群依次对 `nats:2.8.4`、`2.9.25`、`2.10.22`、`2.11.17-alpine`、`2.12.15`、`2.14.11`、`2.15.4` 探测。7 个版本默认配置结果一致：`max_payload=1048576`、`headers=true`、header 往返成功、无响应者请求返回 `nats: no responders available for request`、nats.go 本地超限拒绝 `nats: maximum payload exceeded` 且连接保持可用、raw TCP 超限收到 `-ERR 'Maximum Payload Violation'` 后服务端关闭连接。默认 `max_payload` 下未观察到版本差异；自定义 `max_payload` 跨版本 reload 仍未验证。
- **route 端口选择性过滤（netns 实验）**：新增 `deploy/wsl/netns-route-port.sh` 与 `cmd/routeprobe`。在非特权 `unshare -rnm` 内创建 3 节点 + 客户端 netns，bridge/veth 互联后仅在 `wan-s2` egress 挂 `tc prio`（显式 `priomap 0` 使未匹配流量走 1:1）+ `u32` 过滤源/目的 TCP 端口 6222 到 `netem loss 100%`。实测直连 `wan-s2:4222` 请求成功返回 `pong`，经 `wan-s1:4222` 的跨节点请求因 route 到 wan-s2 被隔离而失败 `nats: no responders available for request`；首次运行发现默认 `priomap` 会把优先级 0 映射到第二个 band 导致 4222 也被丢弃，显式 priomap 修复后通过。该过滤随后由 ADR-CL-063 接入 Docker sidecar `cluster-link-faults` 后端。
- **离线重评 `recheck`**：新增 `chaos recheck --artifacts <dir> [--out <dir>]`（默认写 `<dir>/recheck`，不覆盖原产物），从 `summary.json`/`resources.json`/`faults.jsonl`/`metrics-*.json`/`micro-checks.json`/`cancel-checks.json` 与流式 `calls.jsonl` 重新执行当前 oracle（流式解码，不把完整账本载入内存）。`runner` 新增持久化 `cancel-checks.json`；旧产物缺少该文件且含 `expect_cancel` 调用时只跳过 cancel 校验并写入 warning，避免伪造观测或误报。实测：2h artifacts 2,329,504 calls 重评耗时 59.3s，strict/lenient PASS、known-boundaries=1（`connection-loss-client-stream-tail` `/svc01/Collect`）；30s artifacts PASS；旧版 `check13-opening-cancel` 告警并跳过 50 个 expect_cancel 校验；新跑 `opening-cancel` 8s 写入 80 条 cancel-checks 且 recheck 无告警 PASS，`smoke` 6s 写入空数组并 recheck PASS。新增 `internal/engine/recheck_test.go`。
- **client-stream 尾部丢失确定性回归**：新增 `repro/clientstreamtail/repro_test.go`（`CHAOSLAB_REPRO=1` 门控），通过 `internal/fault` 代理在 client→server 方向定向丢弃 3 个 `msg` 帧、保留 open 内嵌首消息与 `close-send`。实测 control 响应 `abcd`/服务端收到 4 条；故障组响应仅前缀 `a`/服务端仅收到 1 条，proxy 观察到 open 与 close-send，客户端仍得到成功响应，固定了 at-most-once `connection-loss-client-stream-tail` 边界。
- **证据**：`gofmt`、`go vet ./...`、`go test ./...`、`go test -race ./...` 通过；`CHAOSLAB_REPRO=1 go test ./repro/clientstreamtail -v -count=1` 与 `-race` 通过；Docker/WSL 实验后容器与 netns 均已清理。未修改 connectnats 线协议/API/默认值。

## ADR-CL-063 Docker sidecar route 端口选择性过滤（cluster-link-faults 扩展）

**状态**：已采纳

- **后端实现**：扩展 `internal/target/connectnats/cluster_link_faults.go`，在现有 node-2 sidecar 定向 netem/带宽阶段后增加 route-port-only 阶段：`tc qdisc replace dev <iface> root handle 1: prio bands 3 priomap 0 0 ... 0` 显式把未匹配流量送入 `1:1`，再用两条 `u32` filter（TCP protocol 6，匹配 ip dport/sport 6222）把 route 流量送入 `1:2` 的 `netem loss 100%`。清理统一 `tc qdisc del dev <iface> root`，失败路径也回滚 root qdisc。
- **断言**：`cluster-link-faults` 新增 `route-port-only-isolation` 与 `route-port-only-recovery` 两项 `cluster-check`。过滤期间 node-1 pinned 客户端调用 node-2 独有 `/gw/GwEcho` 服务，要求 4 个调用全部干净失败（仅允许 `deadline_exceeded`/`unavailable`/`data_loss` 且无 unexpected）；同时新建的 node-2 pinned 直连客户端调用同一服务 4 次全部成功，服务端 `server:link#node2` 的 `/gw/GwEcho` ended delta 必须等于 4，以证明 4222 未受影响。随后删除 qdisc，轮询跨节点调用直到恢复（最多 10s），并将该区间记录为 `route-partition` 故障窗口（target `link-route:<sidecar>`）。
- **实测**（Windows Docker Engine，nats:2.15.4，`chaoslab-net-1/2/3`）：`cluster-link-faults --seed 1` 31 calls（26 ok + 5 error：4 个隔离期 `deadline_exceeded` + 1 个恢复首轮失败重试），strict/lenient PASS、known-boundaries=0；`route-port-only-isolation` 通过：`cross={successes=0 clean_failures=4 unexpected=0 deadline=4 unavailable=0 data_loss=0}`、`direct_ok=true direct_delta=4 direct_avg_ms=0.7`；`route-port-only-recovery` 通过：`attempts=2 avg_ms=111.3`。同场景基线平均 0.6ms、netem 104.9ms、带宽 1227.6ms。`--seed 2` 31 calls PASS（direct 1.8ms、recovery attempts=2 121.0ms）；`go run -race` seed1 31 calls PASS（direct 1.5ms、recovery attempts=2 215.6ms）。故障窗口 3 个（proxy-delay / proxy-bandwidth / route-partition）；验证后 `docker compose ... down -v` 清理。
- **门禁**：`gofmt`、`go vet ./...`、`go test ./...`、`go test -race ./...` 通过；未修改 connectnats 线协议/API/默认值。Docker sidecar route-port-only 边界由此关闭，仅保留物理跨机 WAN、极端 CPU 饥饿、更老版本与 4h 以上 soak 等未验证项。

## ADR-CL-064 NATS 支持矩阵收敛为最近 N-2（2.12.15 / 2.14.11 / 2.15.4）

**状态**：已采纳

- 背景：`2.8.4`/`2.9.25`/`2.10.22`/`2.11.17` 已过老，继续维护向下兼容（尤其为 2.8.4 拆分 `lame_duck` 配置）投入产出比低；支持目标收敛为最近 N-2 版本线。
- 当前支持矩阵：`nats:2.15.4`（N，默认，全集群/故障/TLS/gateway/轮换场景）、`nats:2.14.11`（N-1，五场景 PASS）、`nats:2.12.15`（N-2，五场景 PASS；NATS 跳号跳过 2.13，没有发布版本，因此 N-2 为 2.12.15）。三者此前均已实跑，默认 `headers`/`max_payload` 探针结果一致（ADR-CL-058/060/062）。
- 历史版本：`2.8.4`/`2.9.25`/`2.10.22`/`2.11.17` 仅保留在 ADR-CL-046/051/057/058/060 的历史观察记录，不进入默认探针列表与支持矩阵；2.8.4 `cluster-smoke` duration 解析、2.9.25 `cluster-tls-leaf` leafnode loop 作为历史边界，不再作为修复目标。
- 变更：`deploy/docker/version-matrix.ps1` 默认 `-Images` 收敛为 `nats:2.12.15`、`nats:2.14.11`、`nats:2.15.4`（仍可用 `-Images` 显式覆盖探测其他 tag）；`deploy/docker/README.md` 与 `docs/verification.md` 同步支持矩阵与历史边界说明。
- 证据：仅调整默认矩阵与文档，不修改运行时代码与被测库；重新运行 3 版本 `version-matrix.ps1` 通过（3 个 JSON 探针结果与既有结论一致），`go test ./...` 通过。

## ADR-CL-065 最近 N-2 跨版本 cluster-reload/max_payload 与极端 CPU 饥饿

**状态**：已采纳

- **跨版本 cluster-reload/max_payload**：在支持矩阵的 3 个镜像（`nats:2.12.15`、`2.14.11`、`2.15.4`）上分别以 seed1/seed2 运行 `cluster-reload`（同一 compose、`--cluster-containers chaoslab-nats-1/2/3`、`--cluster-configs deploy/docker/nats-{1,2,3}.conf`）。6 次运行均为 4 calls、3 项 cluster-check PASS、strict/lenient PASS、known-boundaries=0：基线 96 KiB 成功；SIGHUP 写入 `max_payload: 65536` 后日志出现 `max_payload = 65536`、小调用成功、96 KiB 返回 `unavailable`（`NATS connection closed`）；恢复原配置后新连接 96 KiB 成功；`max-payload` 故障窗口分别约 990ms/1110ms/1005ms，三版本行为一致。
- **极端 CPU 饥饿**：Docker/cgroup 直接设置 `STRICT_CPUS=0.001` 时容器 init 失败：`failed to write "100 100000" ... cpu.max: invalid argument`，表明最小 CPU quota 为 0.01 CPU。改用 `NATS_IMAGE=nats:2.15.4-alpine` + `STRICT_CPUS=0.01`，在容器同 cgroup 内用 `docker exec -d ... sh -c 'echo $$ >/tmp/burn.pid; while :; do :; done'` 启动 CPU busy loop 与 `nats-server` 共享 0.01 CPU：
  - 1 burner/节点：`cluster-smoke --call-timeout 2s` 72 calls 全部 ok，wall 42.4s，avg 413.2ms / min 0ms / max 1299.6ms，strict/lenient PASS；杀 burner 后恢复 72 calls PASS，wall 5.3s，avg 34.3ms / max 200.9ms。
  - 2 burners/节点：72 calls 中 61 ok + 11 `deadline_exceeded`，wall 94.5s，avg 951.8ms / max 2001ms；strict/lenient 各 13 条 findings（11 条 `error-code-not-allowed` deadline_exceeded + 2 条 `micro-check` cluster-roundtrip），这是未注入故障窗口下的预期超时判定，不是 connectnats 缺陷；NATS 进程/容器保持存活，杀 burner 后同一容器恢复 72/72 PASS，wall 5.9s，avg 43ms / max 203.3ms。
- **边界**：当时低于 0.01 CPU 的硬配额与宿主机 CFS 调度饥饿尚未验证；后续由 ADR-CL-066 用显式 `cpu_period`/`cpu_quota` 与 CFS 权重补齐。未修改 connectnats 线协议/API/默认值。
- **证据**：`artifacts/cluster-reload-nats-{2.12.15,2.14.11,2.15.4}[-seed2]`、`artifacts/cluster-smoke-cpu-starvation-{1,2}`、`artifacts/cluster-smoke-cpu-recovery-{1,2}`；`go test ./...` 通过（仅新增实验/文档，不变更运行时代码）。

## ADR-CL-066 低于 0.01 CPU 的硬配额与宿主机 CFS 调度饥饿

**状态**：已采纳

- **低于 0.01 CPU 的硬配额**：Docker `cpus` shorthand 的下限仍为 0.01 CPU（`STRICT_CPUS=0.001` 报 `failed to write "100 100000" ... cpu.max: invalid argument`），但显式 `cpu_period`/`cpu_quota` 可以设置更低硬配额：新增 `deploy/docker/docker-compose.cpu-quota.yml`（默认 `cpu_period=1000000`、`cpu_quota=1000` = 0.001 CPU；不能与设置 NanoCPUs 的 `docker-compose.strict.yml` 叠加，否则报 `Nano CPUs and CPU Period cannot both be set`）。实测 0.001 CPU 下三个 NATS 容器均 Up/running，但 `cluster-smoke` setup 全部失败 exit 2、0 calls：4s 后跑为 `connect chaos-mount-primary ... dial tcp 172.19.0.3:4222: i/o timeout`，等待 8s 后跑为 `connect chaos-mount-replica ...: EOF`（均写入 `artifacts/cluster-smoke-cpuquota-0.001`，最后一次为 EOF），说明 0.001 CPU 下 NATS 进程存活但无法在握手超时内稳定服务；随后对同一批容器执行 `docker update --cpu-period=1000000 --cpu-quota=10000`（0.01 CPU），`cluster-smoke --call-timeout 2s` 72 calls 全部 PASS，wall 4.7s（`artifacts/cluster-smoke-cpuquota-recovery`）。`cpu_period` 最大 1s、`cpu_quota` 最小 1ms，因此该路径可达的硬配额下限为 0.001 CPU（period=2000000 被 Docker 拒绝）。
- **宿主机 CFS 调度饥饿**：新增 `deploy/docker/docker-compose.scheduler-starvation.yml`，把三个 NATS 节点固定到 CPU 0 并设 `cpu_shares=2`；NATS 就绪后单独启动最大权重 CPU loop（`docker run --cpuset-cpus=0 --cpu-shares=262144 ... sh -c 'while :; do :; done'`，cgroup 权重约 10000 对 NATS 每节点约 1）。实测 `cluster-smoke --call-timeout 1s` setup 失败 exit 2、0 calls（`connect chaos-client ... dial tcp 172.19.0.4:4222: i/o timeout`，wall 18.0s）；`docker rm -f chaoslab-cpu-stress` 后同一批 NATS 容器恢复 72 calls 全部 PASS，wall 3.5s（`artifacts/cluster-smoke-scheduler-starvation-2` / `cluster-smoke-scheduler-recovery-2`）。注意不要在同一 compose 调用的启动阶段同时拉起 stress 容器，否则会阻塞 NATS 节点启动。
- **边界**：低于 0.001 CPU 的硬配额受 cgroup quota/period 约束未验证；宿主机内核实时调度（`chrt`/RT 优先级）/非 Docker CFS 权重饥饿未验证。未修改 connectnats 线协议/API/默认值。
- **证据**：`deploy/docker/docker-compose.cpu-quota.yml`、`deploy/docker/docker-compose.scheduler-starvation.yml`、`artifacts/cluster-smoke-cpuquota-0.001`、`artifacts/cluster-smoke-cpuquota-recovery`、`artifacts/cluster-smoke-scheduler-starvation-2`、`artifacts/cluster-smoke-scheduler-recovery-2`；`go test ./...` 通过（实验与文档为主）。

## 已知限制

- 当前本地故障实现仍基于单 NATS 实例与 13 种故障；定向场景已覆盖 opening/late/credit/slow-consumer/restart/cancel/callback-panic/protocol-adversarial/resource-limits/replica-failover/reconnect-patterns/burst/compound-faults/soak。已提供本地 Docker 3 节点集群（`deploy/docker`）、`cluster-smoke` 只读外部集群场景、`cluster-faults` 节点 kill/优雅 stop/lame-duck/start/failover 场景、`cluster-network-faults` 节点网络分区/netem 场景、`cluster-reload` SIGHUP 配置重载场景、`cluster-auth` ACL/auth 动态重载与错误映射场景、`cluster-tls-leaf` TLS 集群+leafnode 场景、`cluster-gateway` 双集群 gateway 场景及其节点故障、`cluster-tls-gateway` mTLS gateway 场景、`cluster-cert-rotation` 叶证书+CA 根轮换场景、`cluster-link-faults` 定向链路 netem/带宽与 route 端口过滤场景、`cluster-leaf-faults` TLS leafnode 故障场景；30m/2h/4h 流式 `soak`（2h 1 条 known-boundary、4h 无 finding）、最近 N-2 版本矩阵 `2.12.15`/`2.14.11`/`2.15.4` 的冒烟、`headers`/`max_payload` 探针与 `cluster-reload`（更老 2.8–2.11 仅历史记录，不列入支持矩阵，ADR-CL-064）、受限/更严格/进程级 fd/OOM kill 资源矩阵及极端 CPU 饥饿（0.01 CPU + 同 cgroup burner、0.001 CPU 硬配额、CFS 权重饥饿，ADR-CL-065/066）、netns/veth WAN 仿真、netns 与 Docker sidecar route 端口选择性过滤、`recheck` 离线重评和 Linux SIGTERM/SIGINT 专项已实跑；仍剩物理跨机 WAN、低于 0.001 CPU 的硬配额、宿主机内核实时调度饥饿、4h 以上长时 soak 尚未全部验证（详见 docs/verification.md）。
- `--faults` 顺序即故障时序顺序，故障之间按负载时长均分时间槽；极短 duration 下窗口可能被压缩到最小值 250ms。通用 `light`/`heavy` 的 `--faults` 规划仍不重叠；重叠/复合窗口通过 `compound-faults` 场景固定 profile 覆盖，且未包含会竞争同一 `nats-server` 重启权的 `nats-kill + max-payload`。
- Windows 上 nats-stop 回退 Kill，无法在本地验证优雅停止路径；Linux/WSL 可验证。
- fd 统计仅在 `/proc/self/fd` 可读时可用（Linux/WSL），Windows 上 `fds_known=false`，fd 判定跳过。
- 同 seed 确定性覆盖拓扑、负载分布、payload 与抖动序列，但不保证 goroutine 调度和真实时间的逐次一致。
- 端到端场景运行需要本地 `nats-server` 二进制，不在 `go test ./...` 中自动执行。
- `artifacts/` 下的实跑产物（包括 F-001 引用的 `dev-linger-cancelonly`）不随仓库发布；finding 中的最小复现可通过 `CHAOSLAB_REPRO=1 go test ./repro/openingcancel -v -count=1` 重新运行。
