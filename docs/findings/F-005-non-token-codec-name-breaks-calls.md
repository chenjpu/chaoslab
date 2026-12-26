# F-005：`WithCodecs` 接受非 token codec 名称，CR/LF 被 `nats.go` 清洗后每次调用 `Unimplemented`

- **状态**：已修复（`connectnats-go` PR #18 / commit `61f3f8f` / ADR-101）
- **分类**：hardening（构造期校验加固，不计入运行时 bug finding）
- **发现方式**：`chaoslab` #18 选项矩阵探针；最小复现位于 `repro/optionmatrix/repro_test.go` 的 `TestNonTokenCodecNameRejected`
- **影响版本**：`github.com/chenjpu/connectnats` commit `1b31d65`（修复前 `main`）
- **规范/契约依据**：`connectnats-go/docs/protocol.md` §5.4（`Connect-Codec` 是 token）、`docs/design.md` 编码字段、ADR-101
- **严重度**：低（hardening）。仅当用户注册非 token 的自定义 codec 名称时触发；配置错误被延迟到每次调用：注册名在发送 header 时被 `nats.go` 清洗，对端看到不同名称，所有调用返回 `Unimplemented`；空串/空格名称也会通过构造但违反协议 token 约束。

---

## 1. 现象与触发条件

使用 `WithCodecs(custom)` 注册一个 `Name()` 返回非 token 的自定义 codec（例如 `"bad name"`、`"bad,name"`、`""` 或 `"bad\r\nname"`），`Mount` 与 `NewTransport` 都接受：

- 协议规定 `Connect-Codec` 是 token；`options.validateEncoding` 只校验 compressor 名称 token，没有校验 codec 名称。
- `nats.go` 写 header 值时不拒绝 CR/LF，而是把 `\r`/`\n` 清洗成空格（`writeHeaderValue`）。因此注册名 `"bad\r\nname"` 上线后对端收到 `"bad  name"`，服务端按未知 codec 返回 `Unimplemented`，每次调用必失败：
  `unimplemented: unknown codec "bad  name": supported codecs are [bad\r\nname]`（错误显示中的注册名含换行）。
- `"bad name"`、空串等虽然同库两端可能“碰巧”通过字符串比较，但违反协议 token 约束，与其他实现或严格解析器不互通。

## 2. 根因路径

涉及 `connectnats-go/connectnats.go`：

1. `options.validateEncoding` 检查 `codecs` 非空、元素非 nil、`sendCodec` 已注册，但未对 `codec.Name()` 调用 `validListElement`/token 校验。
2. `codecList` 直接缓存 `codec.Name()`；客户端在 `open`/一元请求 header 中通过 `setHeaderValue` 写入 `Connect-Codec`，服务端 `parseRequestEncoding` 用相同字符串匹配。
3. 非 token 名称（尤其 CR/LF）经 `nats.go` header 清洗后与注册名不一致，或者构造期本应拒绝的非法配置拖到运行期才失败。

## 3. 最小复现

`chaoslab/repro/optionmatrix/repro_test.go`（`CHAOSLAB_REPRO=1` 门控）：

- 以 `WithCodecs(namedCodec{JSON, "bad\r\nname"})` 调用 `NewTransport` 与 `Mount`，断言构造期返回错误。
- 修复前开发期探针实际结果（`WithCodecs` + 无压缩）：
  - `"bad name"`：构造通过，一元调用通过（仅因两端同名）。
  - `"bad\r\nname"`：构造通过，调用失败：`unimplemented: unknown codec "bad  name": supported codecs are [bad\r\nname]`。
  - `""`（空串）：构造通过，调用通过，但违反 token 必须非空。
- 修复后实跑：

```powershell
$env:CHAOSLAB_REPRO = '1'
go test ./repro/optionmatrix -run TestNonTokenCodecNameRejected -v -count=1
```

结果：PASS。

## 4. 修复要点（`connectnats-go` PR #18 / `61f3f8f` / ADR-101）

- `validateEncoding` 对每个 codec 名称调用 `validListElement(name)`，空串、空格、逗号、CR/LF 在 `newOptions` 阶段返回 `connectnats: codec %d name %q is not a token`；`Mount` 与 `NewTransport` 共用该路径。
- `WithCodecs` Godoc 明确“每个 codec 名称必须是非空 HTTP token”。
- `encoding_validation_test.go` 的 `TestEncodingOptionNamesAreValidated` 表驱动覆盖空格/逗号/CRLF/空串 codec，以及 `newOptions`/`Mount`/`NewTransport` 拒绝；不改变合法 codec 的协商行为、线协议、Go API 签名或默认值。
- 文档同步：ADR-101、`docs/decisions/README.md`、`CHANGELOG.md`。

## 5. 验证

- 修复前 `TestEncodingOptionNamesAreValidated` 的四个 codec 子用例在 `newOptions` 均返回 nil 而失败；修复后通过。
- `go test -count=1 ./...`、`go test -race -count=1 ./...`、`go test -run '^TestDocumentationConsistency$' -count=1 .` 通过；本地 Go 1.27.5 Windows 预检，`task budgets` 按平台跳过，`task vuln` 未运行。
- `chaoslab` 复现：`CHAOSLAB_REPRO=1 go test ./repro/optionmatrix -run TestNonTokenCodecNameRejected -v -count=1` 通过。

## 6. 后续建议

- #18 选项矩阵可把“自定义 codec/压缩器名称合法性”作为构造期用例常驻；后续若支持新的编码名称规则（例如大小写或命名空间）需同步 `validListElement`、`protocol.md` §5.4 与两端协商。
- `WithSendCodec` 显式指定非法名称时已由 codec 列表校验覆盖；保留名 `identity` 仅对 compressor 有效，codec 不存在同名保留限制。
