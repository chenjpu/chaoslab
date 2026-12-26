# F-009：一元错误响应正文的 end-stream 元数据被丢弃、解码错误被忽略

- **状态**：已修复（`connectnats-go` PR #22 / commit `a921d0e` / ADR-105）
- **分类**：bug（异常/第三方对端网络输入可达的边界正确性）
- **发现方式**：`chaoslab` #18 选项/编解码探针；最小复现位于 `repro/unaryerrorbody/repro_test.go` 的 `TestUnaryErrorBodyMetadataReachesTrailer`
- **影响版本**：`github.com/chenjpu/connectnats` commit `033e626`（修复前 `main`，含 F-001～F-008 修复）
- **规范/契约依据**：`connectnats-go/docs/protocol.md` §7.3（`end.metadata` 映射到 `CallInfo.ResponseTrailer`，值非法 MUST 判为 `InvalidArgument`，且「帧式与一元路径使用同一条规则」）、§10.1/§13.1（一元错误响应正文是 §7 end-stream JSON）、ADR-105
- **严重度**：中低。需要按 §7 在错误正文携带 trailer 的第三方对端或异常正文；本库服务端当前把 trailer 放在 `Connect-Trailer-*` header，正常库间调用不触发。影响是合法对端的错误 trailer 静默丢失，以及损坏/非法正文 metadata 被 header 状态掩盖。

---

## 1. 现象与触发条件

一元响应带 `Connect-Error-Code` header，正文是 §7 end-stream JSON：

- **合法 trailer**：对端正文为 `{"error":{"code":"internal","message":"boom"},"metadata":{"X-Body":["v"]}}`。调用方 `CallUnary` 返回 `internal: boom`，但 `CallInfo.ResponseTrailer().Get("X-Body")` 为空，应为 `v`。
- **非法 metadata**：对端正文 metadata 值含 `\r`/`\n`/NUL，例如 `{"metadata":{"X-Bad":["a\rb"]}}`。按 §7.3 客户端 MUST 判为 `InvalidArgument`；实际调用方拿到 header 的 `internal: boom`，非法输入被静默接受。
- 同一对端数据在帧式流上由 `handleEnd` 调用 `decodeEndStream`，非法 trailer 值会以 `InvalidArgument` 终止调用、合法 trailer 进入 `ResponseTrailer`，一元路径与帧式路径不一致。

## 2. 根因路径

涉及 `connectnats-go/unary_client.go` 的 `unaryCall.decodeResponse` 错误分支：

1. 调用 `decodeEndStream(raw.Data)` 只取第一个返回值 `decoded`：`if decoded, _, decodeErr := decodeEndStream(raw.Data); decodeErr == nil && decoded != nil { remote = decoded }`。
2. 第二个返回值（正文 `metadata` 形成的 trailer）被 `_` 丢弃，从未写入 `c.info.ResponseTrailer()`。
3. `decodeErr != nil` 被静默忽略，继续返回 header 构造的 remote 错误，导致 protocol §7.3 的校验规则在一元路径失效。

## 3. 最小复现

`chaoslab/repro/unaryerrorbody/repro_test.go`（`CHAOSLAB_REPRO=1` 门控）的 `TestUnaryErrorBodyMetadataReachesTrailer`：

- 进程内 NATS；原始连接订阅一元 method subject，收到请求后向 `request.Reply` 回复 `Connect-Error-Code: internal`、`Connect-Error-Message: boom`，正文为 `{"error":{"code":"internal","message":"boom"},"metadata":{"X-Body":["v"]}}`；
- 连接 `connectnats.NewTransport` 并用 `connect.NewClientContext` 捕获 `CallInfo`，调用 `CallUnary` 后断言错误码 `internal` 且 `ResponseTrailer().Get("X-Body") == "v"`。

修复前实际输出（`main` `033e626`）：

```text
call err=internal: boom (code=internal) trailer=""
ResponseTrailer X-Body = "", want "v"
```

修复后实跑：

```powershell
$env:CHAOSLAB_REPRO = '1'
go test ./repro/unaryerrorbody -run TestUnaryErrorBodyMetadataReachesTrailer -v -count=1
```

```text
call err=internal: boom (code=internal) trailer="v"
--- PASS: TestUnaryErrorBodyMetadataReachesTrailer (0.03s)
```

修复前 `connectnats-go` 单测 `TestUnaryErrorBodyBadMetadataIsInvalidArgument` 也失败：`want code invalid_argument, got internal (internal: boom)`。

## 4. 修复要点（`connectnats-go` PR #22 / `a921d0e` / ADR-105）

- `unaryCall.decodeResponse` 的错误分支保存 `decodeEndStream` 返回的 trailer；先应用 `Connect-Trailer-*` header，再把正文 `metadata` 写入 `CallInfo.ResponseTrailer()`（同名键以 §7 正文为准）。
- `decodeEndStream` 返回错误时直接返回该错误：非法 trailer 值 `InvalidArgument`，坏 JSON/非法 detail 等沿用 `decodeEndStream` 既有 code，与帧式 `handleEnd` 一致；不再被 header 状态掩盖。
- 空正文仍走 header 状态；本库服务端错误正文当前不带 metadata（trailer 走 header），库间调用行为不变。不改线协议、Go API、选项默认值或指标。同步 ADR-105、`docs/protocol.md` §10.1、`docs/design.md` §5.7、`CHANGELOG.md`。

## 5. 验证

- `connectnats-go` 新增 `unary_error_body_test.go`：`TestUnaryErrorBodyMetadataIsDecoded`、`TestUnaryErrorBodyBadMetadataIsInvalidArgument`，修复前均失败、修复后通过。
- `connectnats-go` 本地实跑：改动文件 `gofmt -l` 无输出；`go vet ./...`、`go test -run '^TestDocumentationConsistency$' -count=1 .`、`go test -count=1 -timeout=10m ./...`、`go test -race -count=1 -timeout=20m .` 通过（CI 为权威门禁）。
- `chaoslab` 复现：`CHAOSLAB_REPRO=1 go test ./repro/unaryerrorbody -run TestUnaryErrorBodyMetadataReachesTrailer -v -count=1` 通过。

## 6. 后续建议

- #18 选项/元数据矩阵应覆盖一元错误正文带 trailer 与非法 trailer 值、以及帧式/一元两条路径的校验一致性。
- 若未来本库服务端改为在错误正文携带 trailer，客户端已可直接消费，两端需保持同一优先级约定。
