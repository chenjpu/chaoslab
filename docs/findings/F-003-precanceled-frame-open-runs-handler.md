# F-003：帧式调用在 context 已取消/已过期后仍发布 `open`，服务端 handler 被启动

- **状态**：已修复（`connectnats-go` PR #17 / commit `ef2b008` / ADR-100）
- **分类**：bug（运行时缺陷）
- **发现方式**：`chaoslab` #18 选项/生命周期探针；最小复现位于 `repro/optionmatrix/repro_test.go` 的 `TestPrecanceledFrameCallDoesNotStartHandler`
- **影响版本**：`github.com/chenjpu/connectnats` commit `1b31d65`（修复前 `main`）
- **规范/契约依据**：`connectnats-go/docs/design.md` §5.4（首次 `Send`/`SendHeaders`/`Receive` 发布 `open` 的操作语义）、`docs/protocol.md` §12.1（本地终态）、ADR-100
- **严重度**：中高。调用方看到 `Canceled`/`DeadlineExceeded`，但服务端 handler 已经开始执行，非幂等 handler 可能产生副作用并占用并发槽；若 handler 忽略 ctx，副作用/执行时间可持续到其自行返回。

---

## 1. 现象与触发条件

调用方在创建帧式调用后、首次发布 `open` 前取消 context（或 deadline 已过期），随后调用首次 `Send`（`CallServerStream` 内部立即 `Send`，`CallClientStream` 直接 `Send`/`SendHeaders`/`Receive` 也一样）：

- `CallClientStream`/`CallServerStream` 返回流后，`watchContext` goroutine 与调用方 `Send` 竞争 `clientStream.mu`。
- 如果 `Send` 先取得锁，`sendLocked` 的 `!opened` 分支只检查 `s.terminal`，不检查 `s.ctx.Err()`；`terminal` 尚未被异步 watcher 置位，于是 `publishOpenLocked` 仍把 `open` 发到 procedure subject。
- 服务端收到合法的 `open` 后会 adopt 并启动 handler（随后 `watchContext`/`onContextDone` 才把本侧置终态，必要时走 opening grace 发布 `cancel`）。
- 客户端调用方最终返回 `Canceled`/`DeadlineExceeded`，但远端已经执行了 handler。

一元路径在 `Send` 前由 `sendBlockerLocked` 检查 `ctx.Err()`，不受此问题影响。

## 2. 根因路径

涉及 `connectnats-go/client_stream.go`：

1. `Send` 入口只检查 `s.terminal`/`s.sendClosed`，随后进入 `sendLocked`。
2. `sendLocked` 在 `!s.opened` 时仅检查 `s.terminal`，然后调用 `publishOpenLocked(true, ...)`；没有检查 `s.ctx.Err()`。
3. `watchContext` 是 `newClientStream` 启动的异步 goroutine；当它尚未获得 `s.mu` 时，`s.terminal` 仍为 false。
4. `SendHeaders`/`CloseSend`/`Receive` 首次 `open` 也走 `publishOpenLocked`，窗口相同。

## 3. 最小复现

`chaoslab/repro/optionmatrix/repro_test.go`（`CHAOSLAB_REPRO=1` 门控）：

- 进程内 NATS server，注册 server-stream handler 并原子计数调用次数；
- 循环 100 次：创建已 `cancel()` 的 context → `CallServerStream(ctx, ...)` → 尝试 `Receive`/`Close` → `Flush` → 短暂让服务端调度后断言 handler 调用数为 0。

修复前开发期探针的实际结果：

- 公开 API 探针（`TestProbeExpiredContextDoesNotPublishOpen`，`-count=20`）：约 6/20 次出现 `handler ran for expired context (client err=canceled: context canceled)`。
- 确定性单测（持有 `clientStream.mu` 阻止 `watchContext` 抢先置终态，直接调用 `sendLocked`）：`canceled` 与 `deadline exceeded` 两个子用例均失败，`sendLocked succeeded for an ended context`。

修复后实跑（本地 `connectnats-go` 带修复工作区）：

```powershell
$env:CHAOSLAB_REPRO = '1'
go test ./repro/optionmatrix -run TestPrecanceledFrameCallDoesNotStartHandler -v -count=1
```

结果：PASS（0.28s）。

## 4. 修复要点（`connectnats-go` PR #17 / `ef2b008` / ADR-100）

- 在 `clientStream.publishOpenLocked` 入口（所有首次 `open` 的唯一发布出口，调用方持 `s.mu`）检查 `s.ctx.Err()`；已结束时返回 `contextError(err)`，不发布 `open`、不推进 `opened`/发送序号。
- 取消发生在检查之后、发布之前仍按在途请求处理，由迟到 `ready` 后的 `cancel` 终止。
- 新增 `precancel_test.go` 的 `TestPrecanceledContextDoesNotPublishFrameOpen`，确定性覆盖 `Canceled` 与 `DeadlineExceeded`；不改线协议、Go API、默认值或指标。
- 文档同步：ADR-100、`docs/design.md` §5.4、`docs/decisions/README.md`、`CHANGELOG.md`。

## 5. 验证

- `connectnats-go` 本地 Go 1.27.5（Windows，预检）：改动文件 `gofmt -l` 无输出；`task docs`、`task vet`（含 386 vet）、`task test`、`go test -race -count=1 ./...` 通过；`task budgets` 在 windows/amd64 按设计 SKIP；`golangci-lint run --new-from-rev=HEAD ./...` 0 issue；`task vuln` 未运行。
- 修复前确定性单测失败、修复后 `go test -count=3 -race -run '^TestPrecanceledContextDoesNotPublishFrameOpen$' .` 通过。
- `chaoslab`：`CHAOSLAB_REPRO=1 go test ./repro/optionmatrix -run TestPrecanceledFrameCallDoesNotStartHandler -v -count=1` 通过。

## 6. 后续建议

- #18 的选项矩阵场景应继续覆盖“首次动作前 context 已结束”的所有入口（`Send`/`SendHeaders`/`CloseSend`/`Receive`），并验证服务端 handler 未启动、无并发槽/路由占用。
- 如果未来新增绕过 `publishOpenLocked` 的首帧出口，需要同步加入同样的 context 检查。
