# F-007：一元错误响应丢失 handler 设置的 `CallInfo.ResponseHeader`

- **状态**：已修复（`connectnats-go` PR #20 / commit `22c6d1c` / ADR-103）
- **分类**：bug（运行时缺陷）
- **发现方式**：`chaoslab` #18 选项/元数据探针；最小复现位于 `repro/unaryerrormeta/repro_test.go` 的 `TestUnaryErrorResponseHeaderReachesClient`
- **影响版本**：`github.com/chenjpu/connectnats` commit `0429732`（修复前 `main`，含 F-001～F-006 修复）
- **规范/契约依据**：`connectnats-go/docs/design.md` §5.7（一元 `ResponseHeader`/`ResponseTrailer` 直接来自唯一响应消息）、`docs/protocol.md` §13.1（一元响应消息携带 `Connect-Res-*` 与 `Connect-Trailer-*`）、connect 的 `CallInfo.ResponseHeader` 契约（`connecthttp` 的 `TestCallInfoHeadersOnError` 断言错误响应上的响应头可见）、ADR-103
- **严重度**：中低。错误响应本身与错误码正确，trailer 也正常；只有 handler 在错误响应上设置的响应头丢失。默认配置、文档化用法即可触发，handler 不需要违反契约。

---

## 1. 现象与触发条件

一元 handler 通过 `CallInfoForServerContext` 设置 `ResponseHeader` 与 `ResponseTrailer` 后返回 `*connect.Error`，调用方用 `connect.NewClientContext` 捕获 `CallInfo` 并调用 `CallUnary`：

- 调用按预期返回 handler 的错误码与 message；`ResponseTrailer` 正常读到；
- 但 `ResponseHeader` 为空，handler 设置的响应头（例如限流、追踪或错误上下文）全部消失；
- 同一个 handler 改为 `Send` 成功响应时，`ResponseHeader` 正常到达；帧式流在错误 `end` 前也会先发 `headers` 帧并交付响应头。

## 2. 根因路径

涉及 `connectnats-go`：

1. 服务端 `serverUnaryCall.writeTrailers`（一元成功与错误状态共用）把 `CallInfo.ResponseHeader()` 写成 `Connect-Res-*`，把 `ResponseTrailer()` 写成 `Connect-Trailer-*`，两者都在唯一响应消息的 header 中发出。
2. 客户端 `unaryCall.decodeResponse` 在 `hasCode` 分支解析错误码与 end-stream 正文后只调用 `applyTrailers(header)`；`applyTrailers` 只处理 `Connect-Trailer-*`。
3. 成功分支在 `unmarshal` 之后调用 `decodeMetadata(header, headerResponsePrefix, headerRequestPrefix, c.info.ResponseHeader())`，错误分支没有这一步，因此 `Connect-Res-*` 被静默忽略。

## 3. 最小复现

`chaoslab/repro/unaryerrormeta/repro_test.go`（`CHAOSLAB_REPRO=1` 门控）的 `TestUnaryErrorResponseHeaderReachesClient`：

- 进程内 NATS；一元 handler 设置 `ResponseHeader` 的 `X-RateLimit=7`、回显请求头 `X-Request`，设置 `ResponseTrailer` 的 `X-Trailer=done`，然后返回 `CodeResourceExhausted("slow down")`；
- 客户端带 `connect.NewClientContext`，请求头 `X-Request=hello`，断言错误码与 `ResponseHeader`/`ResponseTrailer`。

修复前实际输出（`main` `0429732`）：

```text
call err=resource_exhausted: slow down (code=resource_exhausted) header="" echo="" trailer="done"
ResponseHeader X-RateLimit = "", want "7"
```

修复后实跑：

```powershell
$env:CHAOSLAB_REPRO = '1'
go test ./repro/unaryerrormeta -run TestUnaryErrorResponseHeaderReachesClient -v -count=1
```

```text
call err=resource_exhausted: slow down (code=resource_exhausted) header="7" echo="hello" trailer="done"
--- PASS: TestUnaryErrorResponseHeaderReachesClient (0.03s)
```

## 4. 修复要点（`connectnats-go` PR #20 / `22c6d1c` / ADR-103）

- `unaryCall.decodeResponse` 的 `hasCode` 分支在 `applyTrailers` 之前、`c.info != nil` 时调用 `decodeMetadata(header, headerResponsePrefix, headerRequestPrefix, c.info.ResponseHeader())`。
- 与成功路径、帧式路径采用同一规则：合法的 `Connect-Res-*` 写入 `CallInfo.ResponseHeader()`；值含 CR/LF/NUL 或出现错方向的 `Connect-Req-*` 时返回解码错误。单条响应消息的总 header 已由 `checkHeaderBytes` 约束，无需新增累计预算。
- 不改线协议、Go API 签名、选项默认值或指标字段；`ResponseTrailer` 路径不变。同步 `docs/decisions.md` ADR-103、`docs/decisions/README.md`、`docs/protocol.md` §13.1、`docs/design.md` §5.7、`CHANGELOG.md`。

## 5. 验证

- `connectnats-go` 新增 `unary_test.go` 的 `TestUnaryErrorResponseMetadata`：修复前失败于 `response header = "", want "error-header"`，修复后通过。
- `connectnats-go` 本地实跑：改动文件 `gofmt -l` 无输出；`go vet ./...`、`go test -run '^TestDocumentationConsistency$' -count=1 .`、`go test -count=1 -timeout=10m ./...`、`go test -race -count=1 -timeout=20m ./...` 均通过（CI 为权威门禁）。
- `chaoslab` 复现：`CHAOSLAB_REPRO=1 go test ./repro/unaryerrormeta -run TestUnaryErrorResponseHeaderReachesClient -v -count=1` 通过。

## 6. 后续建议

- #18 选项/元数据矩阵应覆盖一元成功与错误响应的 `ResponseHeader`/`ResponseTrailer`、多值 header、回显请求头以及 `Connect-Req-*` 错方向/非法值校验。
- 依赖响应头做错误分类或限流的拦截器在调用失败时也会看到完整元数据；后续若修改一元响应元数据的预算口径，需同时覆盖错误路径。
