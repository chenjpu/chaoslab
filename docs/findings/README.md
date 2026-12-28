# Finding 分类与准入规则

本目录记录 `chaoslab` 发现的问题。编号 `F-NNN` 只用于追溯，**有编号不等于是一个 bug**；每个 finding 必须带明确分类，按分类决定是否计入 bug 数量。目标是有实际意义的发现，不为了数量制造 finding。

## 分类

| 分类 | 定义 | 计入 bug 数 | 处理方式 |
| --- | --- | --- | --- |
| **bug** | 在文档化用法、合法配置、契约内 handler/对端下，出现用户可观察的错误结果：错误响应/错误码、重复执行或副作用、取消丢失、挂起、资源泄漏/耗尽、错路由/串话、恢复失败或安全边界失效；或异常对端仅凭网络输入即可触发正确性/资源/安全问题；或库显式承诺的服务端边界未兑现且客户端可观察到错误结果。 | 是 | 保留 finding、最小复现、修复 PR 与回归 |
| **hardening** | 只有非法/极端/反直觉配置、错误命名的自定义 hook 等才会触发，正常部署用法不可达；实质是构造期校验或防御性加固。 | 否 | 标 `hardening`，归入加固提交；不作为抓 bug 成果 |
| **known-boundary** | 已在文档/ADR 中明确声明的限制或取舍（如 `max_subscriptions` 静默放行 P1-01、`Shutdown` 立即中止不排空、`Transport.Close` 无超时或 C6 锁内发布）。 | 否 | 引用已有 ADR/限制，不重复登记为 finding；需要运行证据时单列 boundary |
| **harness** | `chaoslab` 自身的场景、代理、oracle、统计或测试缺陷，不是被测库问题。 | 否 | 直接在 chaoslab 修复并补自测，不写成目标库 finding |

> 保留 `F-004` / `F-005` 等历史编号不重排；分类字段和下面「当前登记」表决定其是否为 bug。`hardening` 即使已有 `F-NNN`，统计 bug 数时也不计入。

## 准入检查（bug 类）

新增或上报 **bug** 前逐项确认：

1. **真实影响**：至少命中一项——错误响应或错误码、handler 重复执行/错误副作用、取消或终止丢失、调用/流挂起、goroutine/订阅/并发槽/内存泄漏、错路由/串话、恢复失败、安全边界失效。没有可观察影响的内部观感不算。
2. **可达性**：能在文档化用法、合法配置、契约内 handler/对端下复现；或者异常对端仅凭网络输入即可触发。只靠非法配置、非 token/保留名的自定义 hook、违反 handler 契约的用法才能到达的，归 `hardening` 或在 finding 中明确写出触发前提并降低优先级。
3. **不是既有边界**：与 `README.md`「已知限制」、`connectnats-go` ADR（如 ADR-032、ADR-042、ADR-082、ADR-093）或已知契约取舍重合的，归 `known-boundary`，不要包装成新 bug。
4. **可复现证据**：有固定版本、最小复现（`repro/<finding>/` 或 `repro/optionmatrix/`，`CHAOSLAB_REPRO=1` 门控）、修复前实际输出与修复后验证；不能只给推断或静态猜测。
5. **一个根因一个 finding**：同一根因的多个症状合并记录；不要为了增加数量拆分症状或把 hardening 改写成运行时 bug。
6. **写清触发前提**：例如是否需要忽略 ctx 的 handler、异常对端、特定非默认选项；前提越苛刻，严重度和优先级越低，结论中不得暗示为默认路径的常见故障。

## 严重度

- **高**：协议 MUST/资源上界被破坏，默认配置下可导致 handler 长时间滞留、并发槽耗尽、副作用重复执行或健康调用失败。
- **中**：非默认但文档推荐的选项/边界组合下出现错误结果或错误码，影响范围有限；恢复路径可用。
- **中低 / 低**：需要 handler 违反契约、异常对端或罕见配置前提的边界正确性问题；或 `hardening` 类构造期校验加固。

## 当前登记

| 编号 | 分类 | 严重度 | 实际意义 / 触发前提 |
| --- | --- | --- | --- |
| F-001 | bug | 高 | opening 取消时阻塞 `Receive` 丢失在途 `ready`，服务端 handler/并发槽滞留至 keepalive 超时，可击穿 `maxConcurrent`。 |
| F-002 | bug | 高 | 一元立即取消的广播先于注册到达被丢弃，默认配置下 handler 与并发槽可永久滞留到 `Shutdown`。 |
| F-003 | bug | 中高 | 已取消/过期的帧式调用仍可能发布 `open`，远端非幂等 handler 在调用方已看到 `Canceled` 后仍执行副作用。 |
| F-004 | hardening | 低 | 仅当用户注册名为保留名 `identity` 的自定义压缩器时触发帧式/一元路径分叉；属构造期校验加固。 |
| F-005 | hardening | 低 | 仅当用户注册非 token 的自定义 codec 名称（如含 CR/LF/空串）时触发；属构造期校验加固。 |
| F-006 | bug（边界） | 中低 | `WithMaxCallDuration` 到期后一元 handler 迟到 `Send` 仍成功、过期后返回 nil 误报 `Unimplemented`；需 handler 超过上限仍发送或返回 nil，边界正确性问题。 |
| F-007 | bug | 中低 | 一元 handler 设置 `CallInfo.ResponseHeader` 后返回错误时，调用方读到空的 `ResponseHeader`（同一响应的 trailer 正常）；默认配置、文档化用法可达，错误响应元数据静默丢失。 |
| F-008 | bug | 中低 | 服务端一元/帧式 `Receive` 在请求 payload 为 0 字节时跳过 `codec.UnmarshalRead`：`Connect-Codec: json` 加空正文的异常请求绕过 codec 进入 handler 甚至返回成功，自定义 codec 也被跳过；需异常/原始对端或拒绝空输入的自定义 codec 才触发。 |
| F-009 | bug | 中低 | 一元错误响应正文的 end-stream `metadata` trailer 被丢弃、正文解码错误被忽略：按 §7 在错误正文带 trailer 的对端调用方读到空 `ResponseTrailer`，非法 metadata 值被 header 状态掩盖而非 `InvalidArgument`；需第三方/异常对端触发。 |

## 新 finding 文档格式

开头字段至少包含：

- `状态`：已修复 / 跟踪中 / 已关闭（含 PR / commit / ADR）
- `分类`：`bug` / `hardening` / `known-boundary` / `harness`
- `严重度`：高 / 中 / 中低 / 低
- `发现方式`、`影响版本`、`规范/契约依据`

正文沿用现有 finding 结构：现象与触发条件、根因路径、最小复现（含修复前实际输出）、修复要点、验证、后续建议。新增或修改 finding 时同步更新本页「当前登记」与主 `README.md` 的 finding 列表。

## 已确认的 known-boundary（不计入登记表）

以下 `#18` 资源限制相关行为已由探针与 `resource-limits` 场景实跑确认，属于既有文档声明或契约取舍，不分配 `F-NNN`、不计入 bug 数，也不写入上方登记表：

- 一元错误响应正文不受 `WithReadMaxBytes`/`WithStreamMaxBytes` 约束且不按压缩头解压（`connectnats-go/docs/protocol.md` §8）。
- `-Bin` 元数据值不校验 base64，双向原样透传（`protocol.md` §6.3 与 connect-go websocket 约定）。
- 帧式 trailer 不受 `WithHeaderMaxBytes` 限制（`connectnats-go/docs/design.md` §12.3）。
- `WithHeaderMaxBytes` 计入整帧全部 header（含 ready/协议头），预算过小时先拒绝 ready。
- open 内嵌首消息计入 `WithStreamMaxBytes`，超限在 handler 前被拒绝（`server_dispatch.go`）。
- 构造期选项校验（负值、`WithWindow(0)` 需 `WithStreamMaxBytes`、keepalive `timeout >= 2*interval` 等）归 `hardening`，由 `repro/optionmatrix` 覆盖。

详细说明与运行证据见主 `README.md`「资源限制相关已知边界」与 `docs/decisions.md` ADR-CL-024。
