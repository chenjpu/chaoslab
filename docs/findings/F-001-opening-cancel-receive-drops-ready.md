# F-001：opening 阶段取消时，阻塞中的 `Receive` 直接 cleanup 丢弃在途 `ready`，绕过 §10.5 宽限期

- **状态**：已修复（`connectnats-go` commit `9bf54d3`，ADR-096）；回归与重跑结果见 §6
- **分类**：bug（运行时缺陷）
- **发现方式**：`chaoslab` 第二批故障 `client-cancel` 实跑（`artifacts/dev-linger-cancelonly`）触发 `streams-not-drained` 与窗口外 `resource_exhausted`；随后用最小复现定位并确认
- **被测版本**：`github.com/chenjpu/connectnats` commit `d93f2607f84bdcced4c612b502ff9a2a584e3d7d`
- **规范依据**：`connectnats-go/docs/protocol.md` §10.5（L573–L583）、§12.1（L633）、§12.4（L676）
- **严重级别建议**：高（协议 MUST 违背；默认配置下服务端 handler 与并发槽最多滞留 90s，可能击穿 `maxConcurrent` 造成健康调用 `resource_exhausted`）

---

## 1. 结论

`connectnats-go` 客户端在流式调用的 `opening` 阶段（已发 `open`、未收 `ready`）被 `context` 取消时，如果调用方正阻塞在 `Receive`，`receiveOne` 会在看到终态后**无条件调用 `s.cleanup()`**，立即 `detach` 响应池路由并结束 reader。这违反了 `protocol.md` §10.5 要求的宽限期（默认 `min(keepaliveInterval, 5s)` = 5s）：

- 宽限期内到达的 `ready` 因为路由已被移除，在 `Transport.dispatch` 里被静默丢弃；
- `handleReady` 不执行，因此不会触发 `StreamReady`，也不会向 `ready.reqInbox` 发布 `cancel`；
- `stopInOpening` 的宽限期 goroutine 因 `settled` 已关闭而提前退出，且 `publishCancel` 因 `ready == false` 是空操作；
- 服务端流保持 `live`，handler 卡在 `Send`（等待 credit）或 `Receive`，并发槽不释放，直到服务端 keepalive 超时（默认 interval 30s / timeout 90s）由 `keepaliveExpired` 回收。

同样的取消若通过 `Close()` 触发（没有阻塞中的 `Receive`），宽限期工作正常：`ready` 到达后立即发 `cancel`，服务端流正常结束。这组 A/B 对照证明缺陷在 `Receive` 的终态清理路径，而不是网络或 `stopInOpening` 本身。

---

## 2. 代码路径与根因

涉及 `connectnats-go/client_stream.go`：

1. `onContextDone()`（L1161–L1183）在 `opened && !ready` 时设置终态、广播 `cond`，然后调用 `stopInOpening()`（L1196–L1211）：
   - 立即释放并发槽；
   - 启动后台 goroutine 保留路由，等待 `settled` 或宽限期计时器，再 `publishCancel()` + `cleanup()`。
   - 按设计，此时**不应**立刻 `cleanup()`。
2. 阻塞在 `receiveOne()`（L538–L579）的调用方被 `cond.Broadcast()` 唤醒，进入终态分支（L558–L561）：

   ```go
   if s.terminal {
       err := s.terminalErr
       s.mu.Unlock()
       s.cleanup()
       if err == nil {
           return io.EOF
       }
       return err
   }
   ```

   这里无条件调用 `cleanup()`。
3. `cleanup()`（L1243–L1269）通过 `cleanupOnce` 立即执行 `stopReader()`（关闭 `finished` 与 `settled`）和 `detach()`（删除响应池路由）。`stopInOpening` 的等待被 `settled` 提前唤醒，随后 `publishCancel()` 因为 `!s.ready` 直接返回（L696）。
4. `ready` 即使已经在路上，到达客户端后 `Transport.dispatch()`（`transport.go` L378–L394）在路由表里找不到 `streamID`，直接丢弃；`handleReady()`（L818–L913）永远不运行，`StreamReady` 不上报，`cancel` 不发布。
5. 服务端没有收到 `cancel`（`peerCanceled` 不会触发），流一直存活到 keepalive 超时；服务端 `keepaliveExpired()`（`server_stream.go` L1016–L1025）最终设置 `terminating`、`cancel()`、`Broadcast()` 并唤醒阻塞的 handler。

补充说明：

- `Close()` 路径（L456–L476）在 `opened && !ready` 时调用 `stopInOpening()` 后直接 `return nil`，不执行 `cleanup()`，因此行为正确。
- 还有其他“已终态再 cleanup”的路径，例如 `abort()`（L1097–L1103）和 `abortPanic()`（L1136–L1140）在 `terminateLocked` 返回 false 时也会直接 `cleanup()`；修复时应一并核对它们是否可能在 opening 宽限期内被触发，而不只改 `receiveOne` 一行。
- `opening_slot_test.go` 的既有测试只覆盖了 `Close()` 后并发槽释放，没有覆盖“阻塞中的 `Receive` 被 ctx 取消”，所以 CI 没有捕获该问题。

---

## 3. 最小复现

复现代码位于：

- `chaoslab/repro/openingcancel/repro_test.go`

默认 `go test ./...` 会跳过（避免未确认 findings 阻断仓库常规测试）。运行方式：

```powershell
$env:CHAOSLAB_REPRO = '1'
go test ./repro/openingcancel -v -count=1
```

复现设计：

- 进程内启动 NATS server（`nats-server v2.15.4`）；
- 客户端经一个 TCP 代理连接 NATS，仅对 `server -> client` 方向注入 300ms 延迟，使 `open` 快速到达服务端、服务端快速发出 `ready`，但 `ready` 在客户端取消时仍在途；
- 服务端挂载 `Count`（server-stream）handler：读请求后向 100 条消息发送，窗口为 16，因此 `ready` 丢失后 handler 会停在 `Send` 等 credit；
- 客户端 `CallServerStream` 后立即在 goroutine 里阻塞 `Receive`，等待服务端已开始该流后 20ms 调用 `cancel()`；
- 断言：`Receive` 返回 `Canceled`；宽限期内收到 `ready` 后客户端应产生 `StreamReady` 并发送 `cancel`，最终客户端 live=0、服务端 ready=1/ended=1/live=0。

当前版本实际输出（失败）：

```text
=== RUN   TestOpeningCancelWhileReceiveBlockedKeepsRoute
=== RUN   TestOpeningCancelWhileReceiveBlockedKeepsRoute/receive-blocked
    repro_test.go:326: protocol.md §10.5 violation: the in-flight ready was dropped and the server stream was not canceled; after ready would have arrived: client started=1 ready=0 ended=1 live=0 | server started=1 ready=1 ended=0 live=1
=== RUN   TestOpeningCancelWhileReceiveBlockedKeepsRoute/close-control
--- FAIL: TestOpeningCancelWhileReceiveBlockedKeepsRoute (2.79s)
    --- FAIL: TestOpeningCancelWhileReceiveBlockedKeepsRoute/receive-blocked (1.86s)
    --- PASS: TestOpeningCancelWhileReceiveBlockedKeepsRoute/close-control (0.93s)
FAIL
```

对照组 `close-control` 使用完全相同的延迟、取消时机与服务端，只把“阻塞 `Receive` + ctx 取消”换成 `stream.Close()`：客户端 `ready=1`，服务端 `ended=1, live=0`，通过。

补充实验（临时脚本，非仓库内测试）：在同样的复现里给两端配置 `WithKeepalive(1s, 2s)`，取消后 1.2s 服务端仍 `live=1`，3.0s 时因 keepalive 超时变为 `ended=1, live=0`。这确认默认配置下滞留上界是 keepalive timeout（90s），而不是永久泄漏，但期间 handler 与并发槽一直占用。

---

## 4. 对 chaoslab 实跑结果的影响

### `artifacts/dev-linger-cancelonly`（仅 `client-cancel`，heavy profile，24 workers，16s）

- 调用 136869 次；`ok=16238`，`error=120631`；
- strict 违规 40894 项（`error-code-not-allowed=40878`，`recovery-failed=16`）；
- lenient 违规 5317 项（`error-code-not-allowed=5280`，`recovery-failed=16`，`streams-not-drained=21`）；
- `metrics-late.json`：服务端仍 live 5090 条，全部在流式过程（`Collect`/`Count`/`Echo`），unary 过程 live=0；其中主 mount 15 个过程合计 4096，正好顶到 `WithMaxConcurrentCalls(4096)` 上限，replica 合计 994；客户端 live=0；
  - 例：`/svc01/Count` 客户端 `started=6519 ready=2289 ended=6519 live=0`，服务端仍 `live=483`；
- `events.jsonl` 在 load/recovery/post/final 阶段多次记录 `quiesce-timeout ... live=5090`，因为 3–5s 的静默等待远短于默认 90s keepalive timeout；
- 因为主 mount 并发槽被滞留流占满，故障窗口结束后健康调用与恢复探针持续收到 `resource_exhausted: server is already handling 4096 concurrent calls`（lenient 下的 `error-code-not-allowed` 与 `recovery-failed`）。
- 已排除 NATS 慢消费者/响应池丢帧：该次运行 `events.jsonl` 无 `nats-error`，`nats-server.log` 无 slow consumer；最小复现中也不依赖慢消费者路径。

### `artifacts/dev-linger-heavy1`（heavy，25s，24 workers，4 故障：`client-cancel`/`client-restart`/`client-shutdown`/`nats-kill`）

- strict PASS(0)，lenient FAIL(21)，21 项全部是 `streams-not-drained`（主 mount/replica 各流式过程）。
- 该组合里存在多种会取消/中断 opening 中调用的故障，符合本 finding 的触发条件；修复后需要重跑确认是否全部消除，再判断是否存在其他泄漏路径。

---

## 5. 建议修复方向（待确认后执行）

不改线协议与公开 API，仅修正客户端终态清理与 opening 宽限期的交互：

1. `receiveOne` 的终态分支不要在 `opened && !ready` 宽限期尚未结束时直接 `cleanup()`；应让 `stopInOpening` 负责路由保留与最终清理，或让 `cleanup()` 在 opening 宽限期内延后 `detach`/`stopReader`（但 `Receive` 仍须立即返回本地 `Canceled` 错误，并已由 `stopInOpening` 释放并发槽）。
2. 核对 `abort`/`abortPanic` 等“已终态”分支，避免它们绕过同一宽限期。
3. 回补回归测试到 `connectnats-go`：覆盖阻塞 `Receive` 被 ctx 取消 / `Close` / 提前 `end` 等场景，断言宽限期内 `ready` 仍被处理并发出 `cancel`、服务端流结束；同时保留既有并发槽与 `Close` 路径测试。
4. 重跑 `chaoslab`：`repro/openingcancel`、`dev-linger-cancelonly`、`dev-linger-heavy1`，再跑 smoke/light/heavy 多 seed 与 `-race`，确认 `streams-not-drained` 与级联 `resource_exhausted` 消失。

---

## 6. 修复与验证（2026-12-26）

- **修复提交**：`connectnats-go` `9bf54d3`（`fix: keep opening grace when Receive sees terminal`，`main`，ADR-096）。
  - `receiveOne` 的终态分支在 `opened && !ready && !peerEnded` 时委托 `stopInOpening` 保留 §10.5 宽限期路由，并立即释放并发槽；`Receive` 仍立即返回本地终止错误。
  - `abort` / `abortPanic` 保持立即清理（传输关闭、池/队列失败、协议违规、keepalive 到期、codec panic），不等待宽限期。
  - 新增 `opening_grace_test.go` 覆盖延迟 `ready`、`Close` 与 ctx 取消、单槽复用、宽限期到期与 `Transport.Close` 立即清理；同步 ADR-096 与设计/生命周期/不变量/变更日志。
- **最小复现**：`CHAOSLAB_REPRO=1 go test ./repro/openingcancel -v -count=1` 与 `-race` 均通过，`receive-blocked` 与 `close-control` 都 PASS。
- **实跑重跑**（本地 Go 1.27.5、NATS v2.15.4、进程内 NATS）：
  - `heavy --seed 1 --duration 16s --workers 24 --services 5 --call-timeout 30s --settle 3s --faults client-cancel`：strict PASS(0) / lenient PASS(0)，84,673 调用（修复前 `dev-linger-cancelonly` strict 40,894 / lenient 5,317 违规）。
  - `heavy --seed 1 --duration 25s --workers 24 --services 5 --call-timeout 30s --settle 3s --faults nats-kill,client-restart,client-cancel,client-shutdown`：strict PASS(0) / lenient PASS(0)，51,953 调用（修复前 `dev-linger-heavy1` lenient 21 项 `streams-not-drained`）。
  - 扩展回归：`smoke --seed 1`（23,261 调用）、`smoke --seed 2`（37,145 调用）与 `light --seed 1`（97,618 调用）默认故障 strict/lenient 均 PASS；`light` 仅记录 Windows `nats-stop` 回退 Kill 的预期 warning。
- **结论**：F-001 的 `streams-not-drained` 与级联 `resource_exhausted` 在该修复后的重跑中消失，未发现新的独立问题。
