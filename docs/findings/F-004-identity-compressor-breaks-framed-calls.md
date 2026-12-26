# F-004：压缩器占用保留名 `identity` 时，帧式调用全部以 `Internal` 失败而一元静默成功

- **状态**：已修复（`connectnats-go` PR #18 / commit `61f3f8f` / ADR-101）
- **分类**：hardening（构造期校验加固，不计入运行时 bug finding）
- **发现方式**：`chaoslab` #18 选项矩阵探针；最小复现位于 `repro/optionmatrix/repro_test.go` 的 `TestIdentityCompressorRejected`
- **影响版本**：`github.com/chenjpu/connectnats` commit `1b31d65`（修复前 `main`）
- **规范/契约依据**：`connectnats-go/docs/protocol.md` §5.4（`identity` 表示不压缩；`Connect-Compressed: 1` 与 identity 同时出现按 `Internal`）、`docs/design.md` 帧编码协商、ADR-101
- **严重度**：低（hardening）。属于构造期校验缺口：仅当用户注册名为保留名 `identity` 的自定义压缩器时触发；修复前所有帧式调用在首次 `open` 处失败，一元路径则使用自定义压缩器并成功，造成同一配置下的路径不一致和协议语义违背。

---

## 1. 现象与触发条件

使用 `WithCompressors(custom)` 注册一个 `Name()` 返回 `"identity"` 的自定义压缩器（并开启压缩，例如 `WithCompressMinBytes(1)`），客户端或服务端 `Mount`/`NewTransport` 均能成功：

- 默认 `WithSendCompression("identity")` 本应表示“不压缩”。但 `options.compressor("identity")` 按名称查到了该自定义压缩器，帧式客户端在 `encodeMessageInto` 中实际压缩了载荷，并写入 `Connect-Compressed: 1` 与 `Connect-Content-Encoding: identity`。
- 服务端帧式解析 `frame.isCompressed("identity")` 按协议拒绝：`Internal: frame open sets Connect-Compressed but the content coding is identity`。
- 一元服务端路径没有这条 identity+compressed 拒绝逻辑，`decompressMessage` 通过自定义 compressor 解压成功，因此一元调用反而成功。
- `identity` 在 `connectnats` 中始终可用且没有对应压缩器（`options.compressor` 注释明确“identity has no compressor and is therefore never returned”）；注册同名压缩器破坏了这一保留语义。

## 2. 根因路径

涉及 `connectnats-go/connectnats.go`：

1. `options.validateEncoding` 对每个 compressor 检查 nil 与 `validListElement(name)`（token 合法性），但没有拒绝 `name == encodingIdentity`。
2. `buildCodingValues` 把 `identity` 与已注册压缩器名称写入映射；默认 `sendCompression = identity` 使 `newClientStream`/`unaryCall` 取 `compressor("identity")` 得到自定义压缩器。
3. 帧式路径的 `isCompressed` 拒绝 identity+compressed，一元路径无相同交叉校验，两个路径行为分叉。

## 3. 最小复现

`chaoslab/repro/optionmatrix/repro_test.go`（`CHAOSLAB_REPRO=1` 门控）：

- 以 `WithCompressors(identityCompressor{gzip})` + `WithCompressMinBytes(1)` 调用 `NewTransport` 与 `Mount`，断言构造期返回错误。
- 修复前开发期探针实际结果：
  - 一元调用：通过（静默走自定义压缩器）。
  - 帧式 server-stream 调用：`Receive: internal: frame open sets Connect-Compressed but the content coding is identity`。
- 修复后实跑：

```powershell
$env:CHAOSLAB_REPRO = '1'
go test ./repro/optionmatrix -run TestIdentityCompressorRejected -v -count=1
```

结果：PASS。

## 4. 修复要点（`connectnats-go` PR #18 / `61f3f8f` / ADR-101）

- `validateEncoding` 在 compressor 名称 token 校验后拒绝 `name == encodingIdentity`，构造期返回 `connectnats: compressor %d name %q is reserved for no compression`。
- 不静默丢弃或改名自定义压缩器；`WithCompressors()` 禁压缩、`WithSendCompression` 和协商逻辑保持不变。
- `WithCompressors` Godoc 写明名称约束；`encoding_validation_test.go` 增加 `newOptions`/`Mount`/`NewTransport` 三处拒绝断言。
- 不改线协议、Go API 签名、选项默认值或指标；新增 ADR-101 并同步 `docs/decisions/README.md` 与 `CHANGELOG.md`。

## 5. 验证

- `connectnats-go` 新增 `TestEncodingOptionNamesAreValidated` 的 `reserved identity compressor` 子用例；修复前 `newOptions` 返回 nil 而使测试失败，修复后通过。
- `go test -count=1 ./...`、`go test -race -count=1 ./...`、`go test -run '^TestDocumentationConsistency$' -count=1 .` 通过；本地 Go 1.27.5 Windows 预检，`task budgets` 按平台跳过，`task vuln` 未运行。
- `chaoslab` 复现：`CHAOSLAB_REPRO=1 go test ./repro/optionmatrix -run TestIdentityCompressorRejected -v -count=1` 通过。

## 6. 后续建议

- #18 选项矩阵应继续覆盖保留名/保留编码与非法 codec 名称组合；新增压缩器或协商规则时同步 token/保留名校验。
- 一元服务端缺少 identity+compressed 的显式交叉校验，但正常配置下 `decompressMessage` 没有 identity decompressor 仍会返回 `Internal`（`frame claims compression but "identity" has no decompressor`）；若未来调整错误消息口径，建议两条路径统一在解析 envelope 时拒绝。
