# 响应内注入结算信息 · 实施方案

> 状态：定稿 ｜ 2026-12-14
> 行号基于当前工作区源码；部署到目标环境后按 §7 复核。

## 1. 方案

| 项 | 内容 |
| --- | --- |
| 目标 | 调用结果内返回 `request_id`、结算费用（人民币元）、用量；正常情况下应用侧无需查账 |
| 实现方式 | Chat relay 路径把结算提前到写出前，结算结果写入 `gin.Context`，写出点读同一份结果注入；同一请求随后的 `Post*ConsumeQuota` 用请求级守卫跳过。任务提交 / 轮询 / 插件结算不提前，保持原时机 |
| 覆盖范围 | Chat 非流式 / 流式、异步任务提交 / 结果查询、认证通过后的失败请求 |
| 不覆盖范围 | 图片生成、STT `json`/`verbose_json`、Claude / Gemini / Responses 流（含 compact）、插件 native presenter；TTS 二进制、STT `text`/`srt`/`vtt`、Realtime / WebSocket、媒体下载；认证失败 / 限流。以上路径不注入响应体，应用侧按 `X-Oneapi-Request-Id` 查账 |
| 字段位置 | 响应体顶层扩展对象 `newapi_billing`（不塞进 `usage`） |
| 表结构 | **不改**；`relaykit` DTO struct **不改**，只在序列化后的字节上注入 |
| 兜底能力 | `X-Oneapi-Request-Id` 响应头 + 按 `request_id` 查账单，保留供断线补查与对账 |

---

## 2. 对外契约

### 2.1 字段

```json
{
  "...原有响应字段...": "...",
  "newapi_billing": {
    "request_id": "20261214103012...",
    "settlement": "settled",
    "amount_cny": "0.012345",
    "usage": { "input_tokens": 35, "output_tokens": 15, "cache_read_tokens": 0 }
  }
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `request_id` | string | Chat relay 的值为 39 位字母数字，取 `c.GetString(common.RequestIdKey)`，与响应头 `X-Oneapi-Request-Id` 一致；任务提交取本次请求的该值（`PrivateData.Execution.RequestID` 保存的就是它，`service/task_plugin_audit.go:17`）；任务结果查询取提交时保存的 `originTask.PrivateData.Execution.RequestID`（`model/task.go:118,168`），与本次 fetch 新生成的响应头不同，应用侧以响应体字段为准，该值为空时退回 `TaskID`（`task_` 前缀，非 39 位） |
| `settlement` | string | `settled` / `pending` |
| `amount_cny` | string \| null | 6 位小数十进制字符串，由统一的格式化函数生成；`pending` 时为 `null` |
| `usage` | object | 按模态输出；取不到的字段不输出，不用 0 冒充 |

`newapi_billing` 在开关开启、响应顶层为 JSON object 且结算成功时出现；开关关闭、顶层非 JSON object、费用计算失败时不出现。应用侧必须容忍字段缺失，不能把缺失当作 `pending`。

流式时在 `[DONE]` 前最后一个数据事件中携带 `newapi_billing`：本来会生成 usage 事件时复用该事件，否则追加一个 `choices: []` 的 terminal chunk（OpenAI `include_usage` 标准形态）：

```json
{
  "id": "chatcmpl-...", "object": "chat.completion.chunk", "model": "gpt-4o",
  "choices": [],
  "newapi_billing": { "request_id": "...", "settlement": "settled", "amount_cny": "0.000730", "usage": { "input_tokens": 35, "output_tokens": 15 } }
}
```

### 2.2 状态语义（区分 `0` 与待结算）

| 场景 | `settlement` | `amount_cny` |
| --- | --- | --- |
| 正常结算，含免费模型 / 实际扣 0 | `settled` | `"0.000000"` |
| 认证通过后的失败请求（预扣异步退回；命中违规扣费时已同步记账） | `pending` | `null` |
| 异步任务提交（已按提交额度结算，完成时按最终用量差额调整）、任务处理中 | `pending` | `null` |
| 任务提交 · immediate 终态（提交时已结算） | `settled` | 实际值 / `"0.000000"` |
| 任务终态且结算标记已落库（含失败已退款） | `settled` | 实际值 / `"0.000000"` |
| 任务终态且结算标记未落库（写回/退款失败、历史任务） | `pending` | `null` |
| 结算失败 / 顶层非 JSON object / 开关关闭 | 不注入该字段 | — |

### 2.3 金额换算

```
amount_cny = quota / common.QuotaPerUnit(500000) * operation_setting.USDExchangeRate(默认 7.3)
```

- `common.QuotaPerUnit` 与 `operation_setting.USDExchangeRate` 从 option 加载时忽略 `ParseFloat` 错误（`model/option.go:702-703,548-549`），会得到 0 / 负数 / NaN / Inf。换算前校验两者有限且为正，否则跳过注入。
- 结果必须非负、有限，用 `strconv.FormatFloat(amount, 'f', 6, 64)` 统一格式化为 6 位小数十进制字符串。
- **不要用 `GetUsdToCurrencyRate()`**：USD 展示模式下它返回 1（`general_setting.go:77-82`）。汇率由 option `USDExchangeRate` 覆盖。
- 与 `controller/billing.go:48-55` 的 **CNY 展示模式**口径一致。站点为 USD / TOKENS 展示时账单接口返回的不是人民币，两者数值不同但可按汇率互算。
- 用量优先取 `RecordConsumeLogParams.PromptTokens / CompletionTokens`；cache tokens 在 `Other.Snapshot()`，映射写法参照 `relay/requestplugin/report.go:305-315`。

### 2.4 返回时机总表

描述**应用侧在什么时刻、从哪里、拿到什么结果**。实现落点见 §4、§5。

| 调用形态 | 客户端拿到结果的时刻 | 返回位置 | `settlement` | `amount_cny` | 应用侧动作 |
| --- | --- | --- | --- | --- | --- |
| Chat 非流式 | 响应体写出时；结算已在写出前完成 | 响应体顶层 `newapi_billing` | `settled` | 实际金额 | 直接展示，无需查账 |
| Chat 流式 | 最后一个数据事件发出后、`[DONE]` 之前 | `[DONE]` 前最后一个数据事件（复用已有 usage 事件，否则追加 terminal chunk） | `settled` | 实际金额 | 读流末尾事件 |
| 异步任务提交 | 提交响应写出时；提交额度已通过 `SettleBilling` 结算，完成时按最终用量差额调整 | 响应体顶层 | `pending` | `null` | 记录 `request_id` 等待完成 |
| 任务提交 · immediate 终态 | 提交响应写出时，金额已在提交时结算 | 响应体顶层 | `settled` | 实际金额 / `"0.000000"` | 直接展示，无需查账 |
| 任务结果查询 · 处理中 | fetch 响应写出时，后台尚未结算 | 响应体顶层 | `pending` | `null` | 继续轮询 |
| 任务结果查询 · 终态 | 结算标记落库后的 fetch（含本次 fetch 触发终态结算） | 响应体顶层 | `settled` | 实际金额 / `"0.000000"` | 直接展示 |
| 任务结果查询 · 终态但标记未落库 | 终态已落库，写回/退款未完成 | 响应体顶层 | `pending` | `null` | 按 `request_id` 查账/人工处理；不要靠继续轮询等待自动结算 |
| 认证通过后的失败请求 | 错误响应 defer 构造错误体时；预扣退款异步执行，命中违规扣费则已同步记账 | 错误响应体顶层（仅 default 分支，见 §5.3） | `pending` | `null` | 按 `request_id` 查账 |
| 结算失败 / 顶层非 JSON object | 写出时跳过注入 | 无该字段 | — | — | 按 `request_id` 查账 |
| TTS 二进制 / STT 纯文本 / WS / 媒体下载 | 响应写出时或连接结束时 | 无该字段 | — | — | 用 `X-Oneapi-Request-Id` 查账 |
| 认证失败 / 限流 | 中间件即返回，请求未进 relay | 无 | — | — | 无 |
| 断线补查 / 对账（任意形态） | 持 `request_id` 任意时刻 | 按 `request_id` 查账单接口 | — | 实际金额 | 对账 |

**时机要点**

- 本方案覆盖的 JSON 类：结算被提前到写出前，**「拿到响应」与「金额确定」是同一时刻**，一次调用即拿到最终值。
- 异步任务：提交时已按提交额度结算，完成时按最终用量差额调整，因此是「先 `pending` → 终态且结算标记落库后的 fetch 给 `settled`」两段式返回；immediate 终态在提交时即为 `settled`。终态判定依据是结算标记，不是 `task.Quota` 的值或任务 status。
- 断线、二进制、长连接：`request_id` 在请求进入时由响应头给出，随时可按它补查账单。

---

## 3. 实现机制

**Chat relay 路径把结算提前到响应写出前执行，结算结果写入 request 级 context，写出点读同一份结果注入；同一请求随后的 `Post*ConsumeQuota` 用守卫跳过。任务提交 / 轮询 / 插件结算各自调用 `SettleBilling`，不经过提前结算路径；任务提交虽复用同一个 gin.Context，但不调用 `Post*`，不受守卫影响。** 现在先写出响应、返回后才调 `Post*ConsumeQuota` 结算，写出时没有金额可带；而 quota 计算所需输入（usage、模型价格、分组倍率、缓存 token、tool 计数）在写出前已全部齐备，只是计算动作排晚了。

1. **写出前调一次结算**：新增 `SettleBeforeWrite(c, info, usage) (*BillingView, error)`，按 `compatible_handler.go:188-195` 的分支规则调用 —— 含 audio tokens 且模型有 audio ratio 走 `PostAudioConsumeQuota`，否则 `PostTextConsumeQuota`。把两个 `Post*ConsumeQuota` 的主体抽成带结算错误返回的内部函数，由它完成额度累计、`SettleBilling` 与消费日志；`SettleBeforeWrite` 调用该主体，并在调用返回后**无条件**设置守卫（此时主体已产生副作用），再按结算结果返回 `(*BillingView, error)`。结算失败不注入（与 §2.2 一致），也不依赖 defer 重试；失败后的预扣/日志状态见 §7“结算失败后的预扣”。
2. **读回同一个 quota**：结算末尾 `model.RecordConsumeLog` 会把 `RecordConsumeLogParams{Quota: summary.Quota}` 写入 `ContextKeyConsumeLog`（`text_quota.go:545-558`；`model/log.go:340-345` 在 `if !LogConsumeEnabled` **之前**写入，关掉消费日志也能取到）。用 `common.GetContextKeyType[*model.RecordConsumeLogParams](c, constant.ContextKeyConsumeLog)` 读回，写法参照 `relay/requestplugin/report.go:305`。audio 分支的 context 回写在 `service/quota.go:391-404`。
3. **组装并注入**：换算金额、拼 `newapi_billing`，用 `ojson.SetRawBytes` 注入序列化后的响应字节再写出（`relay-openai.go:335` 已有注入 `usage` 的先例）。注入值必须由代码构造成合法 JSON，处理 `SetRawBytes` 的 error，并校验顶层是 JSON object（重复 key 只替换首个，不依赖它做容错）。`IOCopyBytesGracefully` 内部用 `len(data)` 自动设 `Content-Length`（`service/http.go:64-65`），**不用手工改 header**。
4. **幂等守卫**：在 `PostTextConsumeQuota` / `PostAudioConsumeQuota` 开头各加 3 行，`billingSettledKey` 定义为 `constant.ContextKey` 类型的新常量（不改 `constant/context_key.go`），`SettleBeforeWrite` 调用结算主体后立即 `c.Set(...)`（结算调用返回后执行）：

```go
// [response-billing] BEGIN
if common.GetContextKeyBool(ctx, billingSettledKey) {
    return
}
// [response-billing] END
```

守卫只跳过**同一请求里 defer 的重复结算**：chat relay 的 14 个 `PostTextConsumeQuota` 与 4 个 `PostAudioConsumeQuota` 调用点受它保护；`PostWssConsumeQuota`（`relay/websocket.go:59`）、任务提交（`controller/relay.go:853,871`）、终态轮询（`service/task_polling.go:708-710,774`，后台 `context.Context`，不经过 `Post*` 守卫）、插件结算（`relay/channel/task/jsplugin/adaptor.go:246-259`）以及 5 个 `ConsumeResponsesQuota` 间接分发点（`relay/responses_websocket.go:462,523,556,612,616`，在 worker goroutine 的新 `gin.Context` 中）都不参与提前结算，保持原样。`requestplugin.Report` 读同一份 context，提前结算只会让它更早拿到值。

**一致性保证**：注入值与消费日志来自同一个 `summary.Quota`；结算失败时不注入该字段，守卫仍保持设置，避免 defer 重复累计用量、重复写消费日志。

提前结算必须放在 `applyUsagePostProcessing` 之后（`relay-openai.go:326` 非流式 / `:190` 流式），否则 `effectiveBillingUsage` 会改变用量口径。

Responses compact 路径在 `DoResponse` 写出响应之后才重新定价结算（`relay/responses_handler.go:82-92`，写出在 `relay/channel/openai/relay_responses_compact.go:31`），不参与提前结算，不在本方案覆盖范围；应用侧按 `X-Oneapi-Request-Id` 查账。

---

## 4. 覆盖范围

| 形态 | 注入位置 |
| --- | --- |
| Chat 非流式 | `relay/channel/openai/relay-openai.go:370` 写出前 |
| Chat 流式 | `HandleFinalResponse` 的 `[DONE]` 前 |
| 任务提交（异步 `pending` / immediate 终态 `settled`） | `controller/relay.go:889-948` 的 host fallback / `openai_video_create` 分支 |
| 异步任务结果查询 | `relay/relay_task.go:493` 写出前，带实际金额 |
| 认证通过后的失败请求 | `controller/relay.go:103-131` 错误 defer 的 default 分支，标 `pending` |
| 图片生成、STT `json`/`verbose_json`、Claude / Gemini / Responses 流（含 compact）、插件 native presenter | 不注入，按 `X-Oneapi-Request-Id` 查账 |
| TTS 二进制、STT `text`/`srt`/`vtt`、Realtime / WebSocket、媒体文件下载 | 不注入，按 `X-Oneapi-Request-Id` 查账 |
| 认证失败 / 限流（中间件即返回） | 不注入，请求进不到 relay |

---

## 5. 代码改动清单

### 5.1 纯新增文件

| 文件 | 职责 |
| --- | --- |
| `service/response_billing.go` | `BillingView`、`SettleBeforeWrite`、`PendingView`、`InjectIntoJSON`、金额换算与格式化、状态判定、开关读取、`billingSettledKey`（`constant.ContextKey` 类型） |
| `setting/config/response_billing_config.go` | 用 `config.GlobalConfig.Register` 注册独立配置模块 |
| `service/response_billing_test.go` | 金额换算、状态语义、注入、幂等守卫单测 |

### 5.2 现有文件改动

| 文件 | 位置 | 改动 |
| --- | --- | --- |
| `service/text_quota.go` | `PostTextConsumeQuota:400` 开头 | 幂等守卫 + 抽出返回结算错误的内部实现 |
| `service/quota.go` | `PostAudioConsumeQuota:294` 开头 | 幂等守卫 + 抽出返回结算错误的内部实现 |
| `relay/channel/openai/relay-openai.go` | `:196` 流式 `HandleFinalResponse` 调用处、`:369` 非流式写出前 | 调 `SettleBeforeWrite` + 注入 |
| `relay/channel/openai/helper.go` | `HandleFinalResponse:193` | 加参数 + OpenAI 分支注入最后事件 |
| `relay/relay_task.go` | `RelayTaskFetch:493` 写出前 | 注入 `newapi_billing` |
| `controller/relay.go` | `:889-948` 任务提交；`:103-131` 错误 defer | 注入 `pending`/`settled`；immediate 终态结算成功后写结算标记 |
| `model/task.go` | `TaskPrivateData:112-144` | 新增私有 JSON 结算标记；按最终额度一次性写回 |
| `service/task_polling.go` | `finalizeTerminalTask:707-715` | 结算/退款确认后写结算标记 |
| 配置默认值 | — | 注册开关（默认 `false`） |

逐处统一用注释标记，便于上游 merge 时识别：

```go
// [response-billing] BEGIN
if view, err := service.SettleBeforeWrite(c, info, usage); err == nil && view != nil {
    responseBody = service.InjectIntoJSON(responseBody, view)
}
// [response-billing] END
```

### 5.3 注入落点要点（实施细节）

- **Chat 非流式**：注入点放在 `RelayFormat` switch 之后、`:370` 之前，避免被 `:328-368` 的整体 `Marshal` 覆盖；仅接 `RelayFormatOpenAI`。注入前校验顶层是 JSON object，否则跳过。
- **Chat 流式**：注入点在 `HandleFinalResponse` 的 OpenAI 分支、`Done(c)` 之前，即 `[DONE]` 事件之前；`relay-openai.go:179-183` 已发出上游最后一个数据事件，usage 到 `:185-190` 才定稿。① 本来会生成 usage 事件（`ShouldIncludeUsage && !containStreamUsage`，`helper.go:199-203`）→ 该事件经 `helper.ObjectData` 内部 marshal 并立即 flush（`relay/channel/openai/helper.go:199-202`、`relay/helper/common.go:284-292`），须把这条路径改成 Marshal + 注入 + `StringData`，事件数不变；② 其余情况（`containStreamUsage` 为真或 `ShouldIncludeUsage` 为假）→ 在 `[DONE]` 前追加一个 `choices: []` 的 terminal chunk（§2.1 示例），用最小 map 构造 payload 而不是复用 `dto.ChatCompletionsStreamResponse`，避免其无 `omitempty` 的 `usage` 字段（`relaykit/dto/openai_response.go:147-155`）多出 `"usage":null`。这也覆盖“上游 usage 事件已发出”（`relay-openai.go:179-183` 写出时金额尚未定稿）和“`include_usage=false` 且上游没带 usage”两种情况；不要只按“上游已带 usage、只发 `[DONE]`”判断。Claude / Gemini 分支（`helper.go:206-262`）不注入。
- **任务提交**：`presentTaskSubmission` 四条分支中，host fallback（`:936-947`）是 `gin.H`，可直接加字段；`openai_video_create`（`:929-935`）返回 typed `*dto.OpenAIVideo`（`controller/relay.go:932`），按 §1 不改 DTO：先 `common.Marshal` 成字节，注入后再 `c.Data` 写出。native stream 分支（`:892-895` 只是检测 `c.Writer.Written()` 后 return，实际写出更早）、插件 native presenter（`:903-928`，body 由 JS 生成）不注入。提交阶段已对 `result.Quota` 执行 `SettleBilling`（`controller/relay.go:871`）并写消费日志；异步任务固定 `pending`，immediate 终态固定 `settled`（金额取 `result.Quota`）。immediate 终态结算成功后还要写下面的结算标记，供任务结果查询使用。
- **任务结果**：终态判定依据是 `finalizeTerminalTask` 结算完成后写入的持久化结算标记，不是 `task.Quota` 的值或任务 status —— 终态状态在 `service/task_polling.go:683` 先落库，`finalizeTerminalTask` 到 `:701` 才结算并回写 `task.Quota`（`service/task_billing.go:344-347,303-306`），而 fetch 是无锁查询（`relay/relay_task.go:509`），仅凭 status + `task.Quota` 会读到“终态 + 仍是预扣值”。表达式结算失败保留预扣（`service/task_polling.go:780-784`）、按次计费（`:793-797`）、成功但无 adaptor 调整（`:798-811`）、`RecalculateTaskQuota` 早退（`service/task_billing.go:315-317,336-339`）、退款失败（`:273-277`）这些分支下，`task.Quota` 不能作为终态结算完成的依据；终态判定统一使用结算标记。`request_id` 取 `originTask.PrivateData.Execution.RequestID`（`model/task.go:118,168`），为空退回 `TaskID`。三条返回分支（`:522` 实时拉取、`:535` `ConvertToOpenAIVideo`、`:548` 通用 `TaskResponse`）注入前统一校验顶层是 object；尤其 `tryRealtimeFetch`（`:561-596`）直接返回上游 body，结构不可控。
  - **结算标记（新增）**：`TaskPrivateData` 新增私有 JSON 字段（`billing_settlement: {settled: bool, final_quota: int}`，不改表结构，并纳入 `TaskPrivateData.Value()` 的空值判断，`model/task.go:244-249`）；`finalizeTerminalTask` 在 `settleTaskBillingOnComplete` 之后，成功任务、失败已退款、失败无需退款时，用一次更新把最终 `task.Quota` 与标记一起写入；`RefundTaskQuota` 返回 false（退款失败）时不写。immediate 终态在 `controller/relay.go:871` 结算成功后写同一标记。fetch 只认标记；标记缺失（含历史任务）一律 `pending`，应用侧按 `request_id` 查账。
- **失败请求**：`controller/relay.go:103-131` 错误 defer 的 default `gin.H` 分支加 `newapi_billing: pending`；退款 defer 早于错误写出执行，但 `info.Billing.Refund` 是异步的（`service/billing_session.go:88-129`），命中违规扣费时才同步记一笔（`relay/request_billing.go:66`，该费用不体现在 `newapi_billing` 中，需按 `request_id` 查账）。SSE 失败走 `writeRelayStreamError`（`:109-113`）、Realtime 走 `helper.WssError`（`:118-120`）、Claude 分支是另一份 `gin.H`（`:120-124`）、任务提交错误走 `respondTaskSubmissionError`（`:549-573,965-969`，写的是 typed `*taskdto.TaskError`），这些分支不注入，应用侧按 `request_id` 查账。认证失败 / 限流不带字段。
- **不覆盖场景**：注入只依据 **new-api 写出那一刻的字节**，与上游返回形态无关 —— 上游返回 JSON 经渠道 adaptor 解码归一化成二进制（火山 / MiniMax TTS、媒体代理 `ContentPath`）时，往 body 加字段会直接破坏音频 / 视频文件。这些路径不注入响应体，应用侧按 `X-Oneapi-Request-Id` 查账。媒体代理下载的是已生成文件、不产生新计费，不注入。

---

## 6. 配置与回滚

| key | 默认 | 说明 |
| --- | --- | --- |
| `response_billing.enabled` | `false` | 总开关 |
| `response_billing.include_usage` | `true` | 附带用量字段 |

配置走现有 `option` 表（只新增 key，不改表结构）。**开关关闭时** `SettleBeforeWrite` 直接返回 `nil`，所有注入点跳过、守卫不触发、结算仍走原有 19 个直接调用点（14 `PostTextConsumeQuota` + 4 `PostAudioConsumeQuota` + 1 `PostWssConsumeQuota`）与 5 个 `ConsumeResponsesQuota` 间接分发点 —— 全链路行为与改造前完全一致，可一键回滚。

---

## 7. 必须注意

| 项 | 处理 |
| --- | --- |
| 扣款时点提前 | 现有代码在 `DoResponse` 返回后的 defer 中结算，客户端断连仍照常扣；`DoResponse` 出错时 `relay/compatible_handler.go:181-186` 直接返回、响应写出失败时 `relay/alpha_search_handler.go:108-117` 不结算。提前结算把时点移到写出前，回归验证覆盖这些路径 |
| 流式追加事件兼容性 | 追加 terminal chunk 时（上游已带 usage、上游 usage 事件已发出、或 `include_usage=false`），`[DONE]` 前会多一个 `choices: []` 事件，**必须实测 OpenAI SDK 与应用方客户端**；验收项 4 覆盖 |
| 账单口径 | 站点非 CNY 展示时账单接口返回 USD，本方案固定 CNY，见 §2.3 |
| 上游升级冲突面 | 改动集中在 `relay/` 高频变更文件。逐处加统一注释标记；每次升级后优先跑 §8 的 1、2、8 项 |
| 实施范围 | 仅本方案；`docs/usage-callback-design.md` 为历史存档，不属于本方案 |
| 目标环境版本 | 部署版本需具备：`PostTextConsumeQuota` 结构、`RecordConsumeLog` 写 context 的位置、`HandleFinalResponse` 分支、任务结算写回 `task.Quota` 的逻辑、`TaskPrivateData` 可新增 JSON 字段 |
| 结算失败后的预扣 | `SettleBilling` 失败沿用 `PostTextConsumeQuota` / `PostAudioConsumeQuota` 原语义：只记录错误日志，`RecordConsumeLog` 仍会写入；`BillingSession.Settle` 在资金来源调整失败时保留预扣，在令牌调整失败时资金来源已提交。提前结算后守卫已置位，defer 不会重试，应用侧按 `request_id` 查账。本方案不新增自动退款；`BillingSession.Refund` 通过 `settled` / `fundingSettled` 防止重复退款 |
| 终态结算中断 | `finalizeTerminalTask` 只在状态 CAS 获胜后调用一次（`service/task_polling.go:683-701`），进程在状态落库后、标记写入前崩溃时，任务不会再结算/重试，fetch 永久 `pending`；immediate 终态在 `controller/relay.go:871` 的 `SettleBilling` 失败或进程中断时同样没有标记，且不会进入轮询。本方案不做自动补偿，应用侧按 `request_id` 查账 |

---

## 8. 验收

**单元 / 集成**

1. **金额一致**：`amount_cny` 由消费日志同一 `Quota` 按 §2.3 格式化得到；6 位小数舍入误差 ≤ 0.0000005 元，不要求反算回整数 quota 完全相等。
2. **只结算一次**：开关开启后 `Post*ConsumeQuota` 净执行一次，余额 / 渠道用量 / 消费日志无重复；结算失败时守卫仍生效、defer 不重复执行，且不注入字段，预扣/日志状态按 §7“结算失败后的预扣”对账。
3. **`0` 与 `pending` 不混淆**：免费模型 `settled` + `"0.000000"`；失败 / 异步提交 / 处理中 `pending` + `null`；字段缺失与 `pending` 可区分。
4. **流式**：`include_usage` 开 / 关两条路径都能在 `[DONE]` 前拿到字段；OpenAI SDK 可正常解析、不报错、不多算 token，且不出现 `"usage":null`。
5. **任务**：成功（差额结算）、失败（退款后 0）、处理中、按次计费、表达式结算失败保留预扣、immediate 终态，以及“终态已落库但结算标记未落库”（含提交结算失败、退款失败、进程中断、历史任务）的 fetch：`pending` 不冒充 `settled`，`settled` 金额与账单一致。
6. **容错**：上游无 usage、阶梯计费、audio tokens 分支、`LogConsumeEnabled=false`、客户端断连、上游返回非 object JSON；免费模型 / 0 扣费注入 `settled` + `"0.000000"`，汇率为 0 / 非有限或金额为 NaN / Inf / 负数时跳过注入。
7. **不回归**：Claude / Gemini / 图片 / STT / embedding 未接入路径的响应字节与基线一致；`requestplugin.Report` 记录不变。
8. **开关关闭**：全链路行为与基线一致（回滚验收）。

**联调**：应用方按 `newapi_billing.request_id` 与 `X-Oneapi-Request-Id` 对照（任务结果以响应体字段为准）、用账单接口核对金额，并验证断线补查；开启 `response_billing.enabled` 后观察错误率与余额差异。
