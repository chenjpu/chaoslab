# F-002：一元请求后立即取消时，取消广播先于注册到达被丢弃，服务端 handler 与并发槽滞留

- **状态**：已修复（`connectnats-go` PR #16 / commit `e9c1c43` / ADR-099）
- **分类**：bug（运行时缺陷）
- **发现方式**：`chaoslab` 一元取消分发竞态压力探针；最小复现位于 `repro/unarycancel/repro_test.go`
- **影响版本**：`github.com/chenjpu/connectnats` commit `fc1353a`（修复前 `main`）
- **规范/契约依据**：`connectnats-go/docs/protocol.md` §13.3（一元取消广播与未知 streamID 规则）、`docs/design.md` §5.7/§6.2、`docs/stream-lifecycle.md` §2/§4、ADR-074、ADR-099
- **严重度**：高。默认配置（一元无 keepalive、服务端无默认调用时长上界）下，handler 等待 `ctx.Done()` 时被丢失的取消会让 handler 与并发名额永久滞留到 `Service.Shutdown`；重复命中可耗尽 `WithMaxConcurrentCalls` 并让后续调用持续 `ResourceExhausted`。带 deadline 或 `WithMaxCallDuration` 时也会占用到上界。

---

## 1. 现象与触发条件

客户端在 `Send` 返回后立即取消一元调用（例如 `context` 取消，或 `Transport.Close`/`Shutdown` 的 best-effort 取消）：

- 客户端在 `Send` 中发布一条请求消息（method subject + `Reply: <prefix>.<token>.<streamID>.resp`）；取消发生时 `publishCancel()` 立即发布 `<prefix>.<service>._cancel.<streamID>`。
- 服务端 `Mount` 为每个服务建立两类订阅：
  - 方法调用：`QueueSubscribe(<prefix>.<service>.>, queueGroup, service.dispatch)`
  - 一元取消：`Subscribe(<prefix>.<service>._cancel.>, service.dispatchCancel)`
- nats.go 为不同订阅分配各自的分发 goroutine。两条消息在连接上按请求→取消顺序到达，但进入各自订阅后可以被并发处理。
- 如果 `dispatchCancel` 先执行，`s.cancelRoutes[streamID]` 尚未由 `registerUnary` 写入，取消按“未知 streamID”直接返回并丢弃；随后请求才完成校验、注册并启动 handler。
- 调用方本地已经返回 `Canceled`，不会重发取消；服务端 handler 收不到 `ctx` 取消，等待 `ctx.Done()` 时没有 deadline 就永远不返回，`cancelRoutes`/`unaryLive`/并发槽一直占用。

既有测试只覆盖已完成调用的重放、未知 streamID、跨服务伪造与风暴，没有覆盖“取消先于请求注册”的分发竞态；`chaoslab` 的通用 `client-cancel` 故障中 handler 多为快速返回或 180ms 内返回，不会暴露长时间滞留。

## 2. 根因路径

涉及 `connectnats-go/unary_client.go`、`unary_server.go`、`server.go`：

1. `unaryCall.Send` 发布请求后检查 `terminal && !cancelSent`，对立即取消补发 `publishCancel()`（ADR-074）。
2. `Service.dispatchCancel` 在 `s.cancelRoutes` 中查找 `streamID`；不存在时直接返回（修复前代码）。
3. `Service.dispatchUnary` 完成 header 校验、并发名额获取与 `newServerUnaryCall` 后才调用 `registerUnary`；同服务另一订阅 goroutine 上的 `dispatchCancel` 可能在此前执行。
4. `registerUnary` 成功把调用写入 `cancelRoutes` 后，`go call.run()` 启动 handler；这次取消已经被丢弃，后续不会再次投递。

## 3. 最小复现

`chaoslab/repro/unarycancel/repro_test.go`（默认由 `CHAOSLAB_REPRO=1` 门控，不进入 `go test ./...`）：

- 进程内 NATS server、独立服务端/客户端连接；一元 handler 阻塞在 `<-ctx.Done()`，不设置 deadline、`WithMaxCallDuration` 或 keepalive。
- 循环 100 次：`NewClientStream(ctx, spec)` → `Send` → 立即 `cancel()` → `Flush` → `Receive` 断言 `Canceled` → `Close()`；通过服务端 `StreamStarted`/`StreamEnded` 统计确认每个请求都已被分发且最终归零。

修复前（`connectnats-go` `fc1353a`）实跑失败：

```text
=== RUN   TestUnaryCancelImmediatelyAfterSendIsNotLost
    repro_test.go:161: unary cancel was dropped before registration: server started=100 ended=68, want 100/100; 32 handler(s) still blocked without a deadline
--- FAIL: TestUnaryCancelImmediatelyAfterSendIsNotLost (3.04s)
```

修复后（PR #16）同一命令通过：

```powershell
$env:CHAOSLAB_REPRO = '1'
go test ./repro/unarycancel -v -count=1
```

开发期等价压力探针在修复前 3–9 次迭代即可命中（如 `iteration 3: 4 unary call(s) survived an immediate cancel`），修复后 200 次循环全部观察到 `context.Canceled` 并释放路由。

## 4. 修复要点（`connectnats-go` PR #16 / `e9c1c43` / ADR-099）

- `Service` 新增按 `(service, streamID)` 的 `pendingCancels` 表（`mu` 保护），TTL 5s、上限 1024；`dispatchCancel` 未命中路由时记录，满时先清理过期条目，仍满则丢弃新条目；`Shutdown`/`closePool` 清空。
- `registerUnary` 在同一临界区消费同键条目并返回；`dispatchUnary` 在 `StreamStarted`/启动 handler 前调用 `cancelFromPeer()`，handler 启动时 `ctx` 已取消、`StreamEnded` 记 `Canceled`，不发送响应。
- 路由命中路径仍 O(1) 无分配；跨服务（路由存在但服务名不匹配）取消仍忽略；新调用使用新的随机 `streamID`，已完成调用的重放不影响后续调用。
- 不改线协议格式、Go API、选项默认值或指标；新增 ADR-099 并同步 `protocol.md` §13.3、`design.md`、`stream-lifecycle.md`、README 与 CHANGELOG。

## 5. 验证

- `connectnats-go` 新增 `unary_cancel_pending_test.go`：
  - `TestImmediateUnaryCancelDoesNotLeakHandler`（独立连接，200 次立即取消循环，断言 handler 收到 `context.Canceled` 且 `cancelRouteCount()==0`）
  - `TestPendingUnaryCancelCancelsLateRegistration`（先发布取消并确认进入 `pendingCancels`，再发请求，断言 handler 被取消、无响应、条目被消费）
  - `TestPendingCancelTableIsBoundedAndExpires`（TTL、上限、过期清理与消费）
- `connectnats-go` 本地 Go 1.27.5：`gofmt`（改动文件）、`go vet ./...`、`CGO_ENABLED=0 GOARCH=386 go vet .`、`go test -run '^TestDocumentationConsistency$' -count=1 .`、`go test -count=1 ./...`、`go test -race -count=1 ./...`、`golangci-lint run ./...` 通过；`TestBenchmarkBudgets` 在 windows/amd64 按设计跳过。
- `chaoslab`：`CHAOSLAB_REPRO=1 go test ./repro/unarycancel -v -count=1` 通过；修复前同一复现失败记录见 §3。

## 6. 后续建议

- 通用场景中的 `client-cancel` 目前主要验证错误码与最终 metrics 归零；若要持续自动捕获此类“取消丢失导致 handler 悬挂”，可在定向场景中增加阻塞型一元 handler 与逐调用 cancel 生效断言，或在 oracle 中增加每个取消调用的服务端 `StreamEnded` 配对/时延检查（与 chaoslab #12/#13 相关）。
- 服务端默认无调用时长上界与一元无 keepalive 仍是既有部署边界（ADR-093）；完整防护建议部署侧配置 `WithMaxCallDuration`/deadline，但库已保证正常分发竞态下取消不再丢失。
