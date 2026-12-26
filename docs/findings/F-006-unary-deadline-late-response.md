# F-006：一元服务忽略 `WithMaxCallDuration` 到期，handler 迟到 `Send` 仍返回成功

- **状态**：已修复（`connectnats-go` PR #19 / commit `1a6ecf8` / ADR-102）
- **分类**：bug（边界正确性，受触发前提限制）
- **发现方式**：`chaoslab` #18 生命周期探针；最小复现位于 `repro/optionmatrix/repro_test.go` 的 `TestUnaryMaxCallDurationRejectsLateSend`
- **影响版本**：`github.com/chenjpu/connectnats` commit `afcb262`（修复前 `main`，含 F-003/F-004/F-005 修复）
- **规范/契约依据**：`connectnats-go/docs/design.md` §8.3（`WithMaxCallDuration` 同时作用于一元调用；超时走 `deadline_exceeded`）、`docs/stream-lifecycle.md`、ADR-040、ADR-102
- **严重度**：中低（边界正确性）。服务端声明了调用总时长上限，但一元路径在 handler 于上限后 `Send` 时仍发布成功响应：客户端可能收到成功（无自己 deadline 或 deadline 更长），handler 在过期后返回 nil 还会被误报为 `Unimplemented`（零消息）。帧式路径无此问题；触发前提是 handler 超过上限仍发送或过期后返回 nil。

---

## 1. 现象与触发条件

`Mount(conn, server, WithMaxCallDuration(50ms))`，一元 handler 不观察 ctx、阻塞 200ms 后调用 `stream.Send("late")`，客户端以 `context.WithTimeout(..., 2s)` 调用：

- `newServerUnaryCall` 用 `min(客户端 Connect-Timeout-Ms, WithMaxCallDuration)` 创建 handler ctx（`context.WithTimeout`），但没有任何上下文 watcher；`serverUnaryCall.Send` 只在 `sent`/`aborted`/`peerCanceled` 上判断，不检查 `ctx.Err()`。
- 50ms 时 ctx 已过期，但服务端没有发布 `DeadlineExceeded` 状态；handler 200ms 时仍把成功响应发到 `respInbox`，客户端收到 `res="late"` 且 `err=nil`。
- 另一个形态：handler 等 `<-ctx.Done()` 后返回 `nil`（未发送消息），`finish` 只看到 zero messages，向客户端返回 `Unimplemented: unary stream has zero messages`，而不是 `DeadlineExceeded`。
- 对比帧式路径：`serverStream.watchContext` 在 ctx 到期时调用 `timeout()` 主动发布 `end(deadline_exceeded)`，且 `Send` 的 `writeBlockerLocked` 检查 `ctx.Err()`/终止态拒绝迟到响应。一元路径缺失这两层。

## 2. 根因路径

涉及 `connectnats-go/unary_server.go`：

1. `newServerUnaryCall` 只在构造期设置 `ctx, cancel := context.WithTimeout(...)`；没有监听 ctx 到期。
2. `serverUnaryCall.run` 直接 `handlerErr := c.callServer(); c.finish(handlerErr)`，没有像帧式流那样的 watcher。
3. `serverUnaryCall.Send` 在发布前不检查 `ctx.Err()`；`sendBlockerLocked` 式的上下文检查只存在于客户端一元路径。
4. `finish` 在 `handlerErr == nil` 时无条件把空的 handler 结果映射为 `Unimplemented`，不区分 ctx 是否已过期。
5. `abortWith` 已具备服务端终止、状态发布与 `statusPublishDone` 等待逻辑（Shutdown/closePool 使用），可以直接复用；缺少的是 deadline 触发点和 Send 的 deadline 检查。

## 3. 最小复现

`chaoslab/repro/optionmatrix/repro_test.go`（`CHAOSLAB_REPRO=1` 门控）的 `TestUnaryMaxCallDurationRejectsLateSend`：

- 进程内 NATS；服务端 `WithMaxCallDuration(50ms)`；一元 handler 阻塞在 release 通道，释放后调用 `stream.Send("late")` 并把 `Send` 结果写入通道；
- 客户端 2s deadline 调用 `CallUnary`；在 500ms 内必须收到 `DeadlineExceeded`（不能等 handler 返回），释放 handler 后其 `Send` 必须返回错误。

修复前开发期探针实际输出：

```text
elapsed=200.5938ms err=<nil> res="late" code=unknown
unary call succeeded after WithMaxCallDuration: res="late"
```

修复前 `TestUnaryMaxCallDurationSilentHandlerReturn` 也失败：`want code deadline_exceeded, got unimplemented (unimplemented: unary stream has zero messages)`；`TestUnaryMaxCallDurationRejectsLateSend` 失败于 `the unary call did not end when WithMaxCallDuration expired`。

修复后实跑：

```powershell
$env:CHAOSLAB_REPRO = '1'
go test ./repro/optionmatrix -run TestUnaryMaxCallDurationRejectsLateSend -v -count=1
```

结果：PASS（0.08s）。

## 4. 修复要点（`connectnats-go` PR #19 / `1a6ecf8` / ADR-102）

- `serverUnaryCall.run` 在 `opts.maxCallDuration > 0` 且 ctx 带 deadline 时用 `context.AfterFunc` 注册 `onDeadline`；到期调用 `abortWith(errorf(CodeDeadlineExceeded, "call deadline expired"))`，复用既有状态仲裁（发送中、已发送、已中止、对端取消、finishing）与 `statusPublishDone` 配对。`defer stop()` 在 cleanup 前注销。
- `serverUnaryCall.Send` 在发布前检查 `errors.Is(ctx.Err(), context.DeadlineExceeded)`；命中时解锁并 `abortWith(unaryDeadlineError())`，返回 `context.DeadlineExceeded`，不编码/不发布迟到成功响应。客户端声明但无 watcher 覆盖的 deadline 也由此兜底。
- `finish` 在 `handlerErr == nil` 且 ctx 已过期时发布 `DeadlineExceeded`（否则保留 `Unimplemented` 零消息语义）。
- 默认 `WithMaxCallDuration(0)` 不注册 watcher，`BenchmarkUnary`/`BenchmarkUnaryDeadline` 热路径不新增分配；不改线协议、Go API 签名、选项默认值或指标。
- 文档同步：ADR-102、`docs/design.md` §8.3、`docs/decisions/README.md`、`CHANGELOG.md`。

## 5. 验证

- `connectnats-go` 新增 `unary_deadline_send_test.go`：`TestUnaryMaxCallDurationRejectsLateSend`、`TestUnaryMaxCallDurationSilentHandlerReturn`；修复前均失败，修复后 `go test -count=3 -race -run '^TestUnaryMaxCallDuration' -v .` 通过。
- 完整本地实际运行：`go test -count=1 -timeout=10m ./...`、`go test -race -count=1 -timeout=20m ./...`、`go test -run '^TestDocumentationConsistency$' -count=1 .`、`go vet ./...` 通过；改动文件 `gofmt -l` 无输出；`task budgets` 在 windows/amd64 按设计 SKIP，`task vuln` 未运行（CI 把关）。
- `chaoslab` 复现：`CHAOSLAB_REPRO=1 go test ./repro/optionmatrix -run TestUnaryMaxCallDurationRejectsLateSend -v -count=1` 通过。

## 6. 后续建议

- #18 场景矩阵应覆盖 `WithMaxCallDuration` 的 unary 与四种帧流形态、handler 阻塞/返回 nil/迟到 Send、以及超时后恢复调用与新调用成功。
- handler 忽略 ctx 时，一元依赖 watcher 及时返回 `DeadlineExceeded`，但 goroutine 与并发名额仍保留到 handler 实际返回（既有 handler 契约，见 README 硬限制与 ADR-032）；部署侧仍需保证 handler 尊重 ctx。
