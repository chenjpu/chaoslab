# F-008：服务端请求解码跳过零长度 payload 的 codec 校验，空 JSON 请求被执行

- **状态**：已修复（`connectnats-go` PR #21 / commit `83ad0ba` / ADR-104）
- **分类**：bug（异常对端网络输入可达的边界正确性问题）
- **发现方式**：`chaoslab` #18 选项/编解码探针；最小复现位于 `repro/emptyjson/repro_test.go` 的 `TestEmptyJSONRequestIsRejected`
- **影响版本**：`github.com/chenjpu/connectnats` commit `a18564c`（修复前 `main`，含 F-001～F-007 修复）
- **规范/契约依据**：`connectnats-go/docs/protocol.md` §5.2/§13.1（0 字节 payload 是合法 proto 消息，但也可能不是合法 JSON；由协商 codec 判断）、`connectproto.JSONCodec` 拒绝零长度输入（`zero-length payload is not a valid JSON object`，connecthttp `TestJSONCodec/empty string` 同口径）、ADR-104
- **严重度**：中低。需要异常/原始对端发送零长度请求正文，或自定义 codec 依赖 `UnmarshalRead` 校验空输入；默认 connectnats 客户端用 JSON codec 会发送 `{}` 而非空字节，因此默认客户端正常调用不触发。影响是 malformed 请求绕过 codec 进入 handler：`Receive` 返回 `nil` 与零值消息，甚至发出成功响应，而非 `InvalidArgument`。

---

## 1. 现象与触发条件

服务端协商 `Connect-Codec: json` 时，异常/原始对端发送零长度请求正文：

- **一元**：请求 header 合法（版本、procedure、`Connect-Codec: json`），`Data` 为空。服务端 `dispatchUnary` 校验通过后，handler 调用 `stream.Receive(&req)` 得到 `nil` 和零值消息，并按零值继续处理甚至 `Send` 成功响应；调用方收到成功响应而不是 `InvalidArgument`。
- **帧式（client/bidi 流的 `msg` 帧；`open` 内嵌消息同理）**：`msg` 帧序号合法、payload 长度 0。handler 的 `stream.Receive` 同样返回 `nil` 与零值消息，服务端可发出成功 `msg` 而不是 `end(invalid_argument)`。
- 使用 `WithCodecs` 注册的自定义 codec 若依赖 `UnmarshalRead` 拒绝空输入，服务端同样跳过该调用；而客户端解码路径一直调用 codec，两端行为不对称。

## 2. 根因路径

涉及 `connectnats-go`：

1. `serverUnaryCall.Receive`（`unary_server.go`）用 `if len(decoded.data) > 0 { codec.UnmarshalRead(...) }` 包裹解码。
2. `serverStream.unmarshalMessage`（`server_stream.go`）用 `if len(message.data) > 0 { codec.UnmarshalRead(...) }` 包裹解码。
3. 这两处守卫只对「空字节对 proto 是合法零值消息」成立；对 JSON codec 与拒绝空输入的自定义 codec，零长度 payload 应被 codec 拒绝并映射为 `InvalidArgument`。传输层按长度跳过解码，等于替 codec 做了决定。

## 3. 最小复现

`chaoslab/repro/emptyjson/repro_test.go`（`CHAOSLAB_REPRO=1` 门控）的 `TestEmptyJSONRequestIsRejected`：

- 进程内 NATS；注册一元 `/svc/X/Ping` handler（`Receive` 成功后 `Send("pong:"+req.Value)`，并记录 handler 是否被调用）；
- 原始 NATS 连接向 `connect.rpc.svc.X.Ping` 发布请求，header 带 `Connect-Protocol-Version: 1`、`Connect-Procedure: /svc/X/Ping`、`Connect-Codec: json`、`Connect-Stream-Type: unary`，`Data` 为 `nil`；
- 断言响应 `Connect-Error-Code` 为 `invalid_argument` 且 handler 未被调用。

修复前实际输出（`main` `a18564c`）：

```text
handler invoked with zero-length JSON payload; response code="" data="\"pong:\""
Connect-Error-Code = "", want "invalid_argument" (response data "\"pong:\"")
```

修复后实跑：

```powershell
$env:CHAOSLAB_REPRO = '1'
go test ./repro/emptyjson -run TestEmptyJSONRequestIsRejected -v -count=1
```

```text
handler not invoked; response code="invalid_argument" data="{\"error\":{\"code\":\"invalid_argument\",\"message\":\"unmarshal message: zero-length payload is not a valid JSON object\"}}"
--- PASS: TestEmptyJSONRequestIsRejected (0.03s)
```

帧式路径的 `connectnats-go` 单测修复前同样失败：`TestStreamEmptyJSONMessageIsInvalidArgument` 报 `want end frame, got msg`。

## 4. 修复要点（`connectnats-go` PR #21 / `83ad0ba` / ADR-104）

- `serverUnaryCall.Receive` 与 `serverStream.unmarshalMessage` 去掉 `len(...) > 0` 守卫，始终用零长度 reader 调用 `codec.UnmarshalRead`，错误按既有口径映射为 `InvalidArgument`。
- `connectproto.BinaryCodec` 对空输入解码出零值 proto 消息，`unary_empty_message`（以及所有零值 proto 请求）行为不变；JSON 空载荷由 codec 返回 `zero-length payload is not a valid JSON object`；自定义 codec 不再被跳过。
- 不改线协议、Go API 签名、选项默认值或指标字段；`ReceiveStats` 的字节统计口径不变。同步 `docs/decisions.md` ADR-104、`docs/decisions/README.md`、`docs/protocol.md` §5.2、`docs/design.md` §5.7、`CHANGELOG.md`。

## 5. 验证

- `connectnats-go` 新增 `empty_payload_test.go`：`TestUnaryEmptyJSONRequestIsInvalidArgument`（修复前 `want an error response, got a message with 7 bytes`）与 `TestStreamEmptyJSONMessageIsInvalidArgument`（修复前 `want end frame, got msg`），修复后通过；`TestConformance/unary_empty_message` 通过。
- `connectnats-go` 本地实跑：改动文件 `gofmt -l` 无输出；`go vet ./...`、`go test -run '^TestDocumentationConsistency$' -count=1 .`、`go test -count=1 -timeout=10m ./...`、`go test -race -count=1 -timeout=20m ./...` 均通过（CI 为权威门禁）。
- `chaoslab` 复现：`CHAOSLAB_REPRO=1 go test ./repro/emptyjson -run TestEmptyJSONRequestIsRejected -v -count=1` 通过。

## 6. 后续建议

- #18 选项/编解码矩阵应覆盖 proto/json/自定义 codec 的零长度请求与响应、压缩后的空消息，以及异常空载荷必须返回 `InvalidArgument`。
- 新增内置 codec 时应明确其零长度输入语义，并复用本路径的 `UnmarshalRead` 校验。
