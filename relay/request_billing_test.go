package relay

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relay/channel/openai"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A stream the upstream ends without a single event is refunded only on a
// channel that does not charge such failures, and it is logged even with
// error logs off.
func TestWaiveEmptyStreamFailure(t *testing.T) {
	require.NoError(t, i18n.Init())
	database := setupRelayChannelDB(t)
	require.NoError(t, database.AutoMigrate(&model.Log{}, &model.User{}))
	previousLogDB, previousRedis := model.LOG_DB, common.RedisEnabled
	previousErrorLog, previousTimeout := constant.ErrorLogEnabled, constant.StreamingTimeout
	model.LOG_DB, common.RedisEnabled = database, false
	constant.ErrorLogEnabled, constant.StreamingTimeout = false, 30
	t.Cleanup(func() {
		model.LOG_DB, common.RedisEnabled = previousLogDB, previousRedis
		constant.ErrorLogEnabled, constant.StreamingTimeout = previousErrorLog, previousTimeout
	})

	stream := func(body string, noCharge bool) (*gin.Context, *relaycommon.RelayInfo) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		info := &relaycommon.RelayInfo{IsStream: true, DisablePing: true, ChannelMeta: &relaycommon.ChannelMeta{}}
		info.ChannelSetting.NoChargeEmptyFailure = noCharge
		helper.StreamScannerHandler(c, &http.Response{Body: io.NopCloser(strings.NewReader(body))}, info, func(string, *helper.StreamResult) {})
		return c, info
	}

	t.Run("no-charge channel fails with the upstream message and logs it", func(t *testing.T) {
		c, info := stream(`{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`+"\n", true)

		apiErr := WaiveEmptyStreamFailure(c, info)

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadGateway, apiErr.StatusCode)
		assert.Equal(t, types.ErrorCodeEmptyResponse, apiErr.GetErrorCode())
		assert.Contains(t, apiErr.Error(), "Overloaded")
		assert.False(t, types.IsSkipRetryError(apiErr), "nothing reached the client, so another channel may answer")
		service.RecordRelayErrorLog(c, 1, apiErr, info)
		var log model.Log
		require.NoError(t, database.Where("type = ?", model.LogTypeError).Last(&log).Error)
		var other map[string]any
		require.NoError(t, common.UnmarshalJsonStr(log.Other, &other))
		assert.Equal(t, true, other["empty_failure"])
	})

	t.Run("charging channel settles as before with the log marked", func(t *testing.T) {
		c, info := stream("", false)

		assert.Nil(t, WaiveEmptyStreamFailure(c, info))
		other := service.GenerateTextOtherInfo(c, info, 1, 1, 1, 0, 0, 0, 1).Snapshot()
		assert.Equal(t, true, other["empty_failure"])
		assert.Equal(t, "error", other["stream_status"].(map[string]any)["status"])
	})

	t.Run("stream with an event is charged", func(t *testing.T) {
		c, info := stream("data: {\"type\":\"message_start\"}\n", true)

		assert.Nil(t, WaiveEmptyStreamFailure(c, info))
	})

	t.Run("final chunk already sent to the client stops retries", func(t *testing.T) {
		c, info := stream("", true)
		helper.Done(c)

		apiErr := WaiveEmptyStreamFailure(c, info)

		require.NotNil(t, apiErr)
		assert.True(t, types.IsSkipRetryError(apiErr))
	})
	for _, noCharge := range []bool{true, false} {
		t.Run("billing writer empty stream waiver="+strconv.FormatBool(noCharge), func(t *testing.T) {
			c, recorder, info, writer := chatBillingContext(t)
			info.ChannelSetting.NoChargeEmptyFailure = noCharge
			info.ShouldIncludeUsage = true
			_, err := openai.OaiStreamHandler(c, info, &http.Response{Body: http.NoBody})
			require.Nil(t, err)
			assert.Contains(t, recorder.Body.String(), "data: [DONE]")
			assert.True(t, info.StreamStatus.WroteAfterNoEvent(c.Writer.Size()))
			apiErr := WaiveEmptyStreamFailure(c, info)
			if noCharge {
				require.NotNil(t, apiErr)
				assert.True(t, types.IsSkipRetryError(apiErr))
			} else {
				assert.Nil(t, apiErr)
			}
			writer.Finish(c, chatDisplay(true), apiErr == nil)
			assert.NotContains(t, recorder.Body.String(), "newapi_billing")
			assert.Equal(t, 1, strings.Count(recorder.Body.String(), "[DONE]"))
		})
	}
}

func chatBillingContext(t *testing.T) (*gin.Context, *httptest.ResponseRecorder, *relaycommon.RelayInfo, *helper.ChatBillingWriter) {
	t.Helper()
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	c.Set(common.RequestIdKey, "request-local")
	c.Header(common.RequestIdKey, "request-local")
	info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: "test-model"}, DisablePing: true}
	writer := helper.BeginChatBilling(c, info)
	writer.Settlement = &service.ChatSettlement{Quota: 50, InputTokens: 35, OutputTokens: 15, CacheReadTokens: 7}
	return c, recorder, info, writer
}

func chatDisplay(includeUsage bool) operation_setting.ResponseBillingSnapshot {
	return operation_setting.ResponseBillingSnapshot{
		ResponseBillingSetting: operation_setting.ResponseBillingSetting{Enabled: true, IncludeUsage: includeUsage},
		USDExchangeRate:        7.3, QuotaPerUnit: 500000,
	}
}

func TestChatBillingJSON(t *testing.T) {
	const original = `{"id":"answer","choices":[],"newapi_billing":1,"newapi_\u0062illing":"forged","raw":9007199254740993123,"nested":{"newapi_billing":1},"usage":{"prompt_tokens":35}}`
	c, recorder, _, writer := chatBillingContext(t)
	response := &http.Response{StatusCode: 201, Header: http.Header{"Content-Type": {"application/json; charset=utf-8"}, "Etag": {"obsolete"}, "Content-Md5": {"obsolete"}, "Digest": {"obsolete"}, common.RequestIdKey: {"request-upstream"}}}
	service.IOCopyBytesGracefully(c, response, []byte(original))
	assert.Equal(t, 201, c.Writer.Status())
	assert.True(t, c.Writer.Written())
	assert.Equal(t, len(original), c.Writer.Size())
	assert.Empty(t, recorder.Body.String())
	assert.False(t, recorder.Flushed)
	writer.Finish(c, chatDisplay(true), true)
	body := recorder.Body.String()
	assert.Equal(t, 201, recorder.Code)
	assert.True(t, recorder.Flushed)
	assert.Equal(t, strconv.Itoa(len(body)), recorder.Result().Header.Get("Content-Length"))
	assert.Equal(t, "private, no-store", recorder.Result().Header.Get("Cache-Control"))
	for _, key := range []string{"ETag", "Digest", "Content-MD5"} {
		assert.Empty(t, recorder.Result().Header.Get(key))
	}
	assert.Equal(t, "request-local", recorder.Result().Header.Get(common.RequestIdKey))
	assert.Equal(t, "request-upstream", c.GetString(common.UpstreamRequestIdKey))
	assert.JSONEq(t, `{"request_id":"request-local","settlement":"settled","amount_cny":"0.000730","usage":{"input_tokens":35,"output_tokens":15,"cache_read_tokens":7}}`, ojson.Get(body, "newapi_billing").Raw)
	assert.NotContains(t, body, "forged")
	assert.Equal(t, 2, strings.Count(body, "newapi_billing"))
	assert.Equal(t, "1", ojson.Get(body, "nested.newapi_billing").Raw)
	assert.Equal(t, "9007199254740993123", ojson.Get(body, "raw").Raw)
	assert.Equal(t, "35", ojson.Get(body, "usage.prompt_tokens").Raw)

	t.Run("already committed", func(t *testing.T) {
		c, recorder, _, writer := chatBillingContext(t)
		c.Header("Content-Type", "application/json")
		c.Writer.WriteHeaderNow()
		service.IOCopyBytesGracefully(c, nil, []byte(`{"id":"sent"}`))
		assert.Equal(t, `{"id":"sent"}`, recorder.Body.String())
		writer.Finish(c, chatDisplay(true), true)
		assert.Equal(t, `{"id":"sent"}`, recorder.Body.String())
	})

	t.Run("split writes, flush and logical header", func(t *testing.T) {
		c, recorder, _, writer := chatBillingContext(t)
		c.Header("Content-Type", "application/problem+json")
		writer.AllowBillingJSON()
		c.Writer.WriteHeader(http.StatusAccepted)
		c.Writer.WriteHeaderNow()
		assert.True(t, c.Writer.Written())
		assert.Zero(t, c.Writer.Size())
		_, err := c.Writer.WriteString(`{"a":`)
		require.NoError(t, err)
		c.Writer.Flush()
		assert.False(t, recorder.Flushed)
		_, err = c.Writer.Write([]byte("1}"))
		require.NoError(t, err)
		writer.Finish(c, chatDisplay(false), true)
		assert.Equal(t, 202, recorder.Code)
		assert.JSONEq(t, `{"a":1,"newapi_billing":{"request_id":"request-local","settlement":"settled","amount_cny":"0.000730"}}`, recorder.Body.String())
	})
	for _, tc := range []struct {
		name, media, encoding, body string
		status                      int
	}{
		{"json array", "application/json", "", `[{}]`, 200},
		{"invalid object", "application/json", "", `{}garbage`, 200},
		{"business error", "application/json", "", `{"error":{"code":"blocked"}}`, 200},
		{"compressed", "application/json", "gzip", `{"choices":[]}`, 200},
		{"binary", "application/octet-stream", "", `{"choices":[]}`, 200},
		{"undetermined", "", "", `{"choices":[]}`, 200},
		{"non-success", "application/json", "", `{"error":{}}`, 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, recorder, _, writer := chatBillingContext(t)
			c.Header("Content-Encoding", tc.encoding)
			c.Header("Content-Type", tc.media)
			service.IOCopyBytesGracefully(c, &http.Response{StatusCode: tc.status}, []byte(tc.body))
			assert.Equal(t, tc.body, recorder.Body.String(), "ineligible bodies do not wait for settlement")
			writer.Finish(c, chatDisplay(true), true)
			assert.Equal(t, tc.status, recorder.Code)
			assert.Equal(t, tc.body, recorder.Body.String())
		})
	}
	for _, tc := range []string{"fallback", "failed", "disconnected", "missing result", "missing request ID"} {
		t.Run(tc, func(t *testing.T) {
			c, recorder, _, writer := chatBillingContext(t)
			c.Header("Content-Type", "application/json")
			service.IOCopyBytesGracefully(c, nil, []byte(original))
			switch tc {
			case "fallback":
				writer.Settlement.Fallback = true
			case "failed":
				writer.Settlement.Err = errors.New("token failed")
			case "disconnected":
				ctx, cancel := context.WithCancel(c.Request.Context())
				c.Request = c.Request.WithContext(ctx)
				cancel()
			case "missing result":
				writer.Settlement = nil
			case "missing request ID":
				c.Set(common.RequestIdKey, "")
			}
			writer.Finish(c, chatDisplay(true), true)
			assert.NotContains(t, recorder.Body.String(), "forged")
			assert.False(t, ojson.Get(recorder.Body.String(), "newapi_billing").Exists())
			assert.Equal(t, "answer", ojson.Get(recorder.Body.String(), "id").Str)
		})
	}
}

func TestChatBillingRetryRestoresHeadersAndDropsPendingBody(t *testing.T) {
	c, recorder, info, first := chatBillingContext(t)
	c.Header("Content-Type", "application/json")
	c.Header("X-Attempt", "first")
	service.IOCopyBytesGracefully(c, nil, []byte(`{"id":"lost"}`))
	first.Finish(c, chatDisplay(true), false)
	assert.False(t, first.SentAnswer())
	assert.False(t, c.Writer.Written())
	assert.Empty(t, c.Writer.Header().Get("X-Attempt"))
	assert.Empty(t, c.Writer.Header().Get("Content-Length"))
	next := helper.BeginChatBilling(c, info)
	c.Header("Content-Type", "application/json")
	service.IOCopyBytesGracefully(c, nil, []byte(`{"id":"next"}`))
	next.Finish(c, chatDisplay(true), true)
	assert.Equal(t, `{"id":"next"}`, recorder.Body.String(), "no charge inherited from the failed attempt")
}

func TestChatBillingRetryAfterHeartbeats(t *testing.T) {
	c, recorder, info, writer := chatBillingContext(t)
	for range 2 {
		helper.SetEventStreamHeaders(c)
		require.NoError(t, helper.PingData(c))
		writer.Finish(c, chatDisplay(true), false)
		assert.False(t, writer.SentAnswer())
		writer = helper.BeginChatBilling(c, info)
	}
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.MarkCompleted()
	info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonDone, nil)
	helper.SetEventStreamHeaders(c)
	require.NoError(t, helper.StringData(c, `{"id":"final","created":1,"model":"test","choices":[{"delta":{},"finish_reason":"stop"}]}`))
	helper.Done(c)
	writer.Settlement = &service.ChatSettlement{Quota: 80}
	writer.Finish(c, chatDisplay(true), true)
	body := recorder.Body.String()
	assert.True(t, strings.HasPrefix(body, ": PING\n\n: PING\n\n"))
	assert.Equal(t, "private, no-store", recorder.Result().Header.Get("Cache-Control"))
	assert.Equal(t, 1, strings.Count(body, "newapi_billing"))
	assert.Contains(t, body, `"amount_cny":"0.001168"`)
	assert.Equal(t, 1, strings.Count(body, "[DONE]"))
}

func TestChatBillingStream(t *testing.T) {
	old := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = old })
	const start = `data: {"id":"chat-1","object":"chat.completion.chunk","created":1700000000,"model":"test-model","choices":[{"delta":{"content":"hi"},"index":0}],"usage":null,"newapi_billing":{"forged":1}}`
	const stop = `data: {"id":"chat-1","object":"chat.completion.chunk","created":1700000000,"model":"test-model","choices":[{"delta":{},"index":0,"finish_reason":"stop"}]}`
	const stopWithUsage = `data: {"id":"chat-1","object":"chat.completion.chunk","created":1700000000,"model":"test-model","choices":[{"delta":{},"index":0,"finish_reason":"stop"}],"usage":{"prompt_tokens":35,"completion_tokens":15,"total_tokens":50}}`
	const usage = `data: {"id":"chat-1","object":"chat.completion.chunk","created":1700000000,"model":"test-model","choices":[],"usage":{"prompt_tokens":35,"completion_tokens":15,"total_tokens":50}}`
	const done = "data: [DONE]"
	for _, tc := range []struct {
		name                              string
		events                            []string
		native, include, confirmed, merge bool
	}{
		{"usage at tail", []string{start, stop, usage, done}, true, true, true, true},
		{"only native usage", []string{start, stop, usage, done}, true, false, true, true},
		{"only billing usage", []string{start, stop, usage, done}, false, true, true, false},
		{"neither usage requested", []string{start, stop, usage, done}, false, false, true, false},
		{"usage on the stop choice stays separate from billing", []string{start, stopWithUsage, done}, true, true, true, false},
		{"billing survives hidden stop-frame usage", []string{start, stopWithUsage, done}, false, true, true, false},
		{"penultimate usage already delivered", []string{start, usage, stop, done}, true, true, true, false},
		{"estimated usage", []string{start, stop, done}, true, true, true, true},
		{"no native usage", []string{start, stop, done}, false, true, true, false},
		{"bare EOF", []string{start, stop, usage}, true, true, false, false},
		{"no terminal choice", []string{start, usage, done}, true, true, false, false},
		{"upstream error", []string{start, `data: {"error":{"message":"bad"}}`, stop, usage, done}, true, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, recorder, info, writer := chatBillingContext(t)
			info.IsStream = true
			info.ShouldIncludeUsage = tc.native
			info.SetEstimatePromptTokens(35)
			_, apiErr := openai.OaiStreamHandler(c, info, &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(strings.Join(tc.events, "\n\n") + "\n\n"))})
			require.Nil(t, apiErr)
			assert.Contains(t, recorder.Body.String(), `"content":"hi"`)
			writer.Finish(c, chatDisplay(tc.include), true)
			body := recorder.Body.String()
			assert.Equal(t, "private, no-store", recorder.Result().Header.Get("Cache-Control"))
			assert.NotContains(t, body, "forged")
			assert.Contains(t, body, `"usage":null`)
			assert.Equal(t, 1, strings.Count(body, "[DONE]"))
			assert.True(t, strings.HasSuffix(body, "data: [DONE]\n\n"))
			assert.Equal(t, tc.native, strings.Contains(body, `"usage":{"prompt_tokens"`))
			assert.LessOrEqual(t, strings.Count(body, `"usage":{"prompt_tokens"`), 1)
			if !tc.confirmed {
				assert.NotContains(t, body, "newapi_billing")
				return
			}
			require.Equal(t, 1, strings.Count(body, "newapi_billing"))
			if tc.native {
				assert.Equal(t, 1, strings.Count(body, `"finish_reason":"stop"`))
			}
			frames := strings.Split(strings.TrimSpace(body), "\n\n")
			last := strings.TrimPrefix(frames[len(frames)-2], "data: ")
			assert.Equal(t, "chat-1", ojson.Get(last, "id").Str)
			assert.Equal(t, "test-model", ojson.Get(last, "model").Str)
			assert.Equal(t, "1700000000", ojson.Get(last, "created").Raw)
			assert.Equal(t, "[]", ojson.Get(last, "choices").Raw)
			assert.Equal(t, tc.merge, ojson.Get(last, "usage").Exists())
			assert.Equal(t, "0.000730", ojson.Get(last, "newapi_billing.amount_cny").Str)
			assert.Equal(t, tc.include, ojson.Get(last, "newapi_billing.usage").Exists())
		})
	}
}

func TestChatBillingEventFraming(t *testing.T) {
	t.Run("no synthetic chunk without reliable identity", func(t *testing.T) {
		c, recorder, info, writer := chatBillingContext(t)
		info.StreamStatus = relaycommon.NewStreamStatus()
		info.StreamStatus.MarkCompleted()
		info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonDone, nil)
		helper.SetEventStreamHeaders(c)
		const chunk = `{"id":" ","created":1,"model":"test","choices":[{"delta":{},"finish_reason":"stop"}]}`
		require.NoError(t, helper.StringData(c, chunk))
		helper.Done(c)
		writer.Finish(c, chatDisplay(true), true)
		assert.Equal(t, "data: "+chunk+"\n\ndata: [DONE]\n\n", recorder.Body.String())
	})

	const first = `data: {"id":"chat-1","created":1,"model":"test","choices":[{"delta":{"content":"a"}}],"newapi_billing":"fake","newapi_\u0062illing":null}`
	const usage = "id: 42\r\nevent: message\r\ndata: {\"choices\":[],\r\ndata: \"usage\":{\"total_tokens\":50}}\r\n\r\n"
	for _, tc := range []struct {
		name, after     string
		end             relaycommon.StreamEndReason
		done, confirmed bool
	}{
		{"merged usage", "", relaycommon.StreamEndReasonDone, true, true},
		{"new content releases previous candidate", first + "\n\n", relaycommon.StreamEndReasonDone, true, true},
		{"error event", "event: error\ndata: {}\n\n", relaycommon.StreamEndReasonDone, true, false},
		{"scanner error", "", relaycommon.StreamEndReasonScannerErr, true, false},
		{"timeout", "", relaycommon.StreamEndReasonTimeout, true, false},
		{"client left", "", relaycommon.StreamEndReasonClientGone, true, false},
		{"no terminator", "", relaycommon.StreamEndReasonDone, false, false},
		{"fragment without terminator", "data: {", relaycommon.StreamEndReasonEOF, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, recorder, info, writer := chatBillingContext(t)
			info.StreamStatus = relaycommon.NewStreamStatus()
			info.StreamStatus.MarkCompleted()
			info.StreamStatus.SetEndReason(tc.end, nil)
			c.Header("Digest", "stale")
			c.Header("Content-Length", "1")
			helper.SetEventStreamHeaders(c)
			_, err := c.Writer.WriteString(": ping\r\n\r\n" + first + "\r\n\r")
			require.NoError(t, err)
			assert.Equal(t, ": ping\r\n\r\n", recorder.Body.String())
			_, err = c.Writer.WriteString("\n")
			require.NoError(t, err)
			assert.Contains(t, recorder.Body.String(), `"content":"a"`)
			assert.NotContains(t, recorder.Body.String(), "newapi_billing")
			assert.Empty(t, recorder.Result().Header.Get("Content-Length"))
			assert.Empty(t, recorder.Result().Header.Get("Digest"))
			writer.AllowUsageTail()
			_, err = c.Writer.WriteString(usage + tc.after)
			require.NoError(t, err)
			if tc.after == "" {
				assert.NotContains(t, recorder.Body.String(), "total_tokens")
			}
			if tc.done {
				helper.Done(c)
			}
			writer.Finish(c, chatDisplay(true), true)
			body := recorder.Body.String()
			assert.Contains(t, body, "id: 42\r\nevent: message\r\n")
			assert.Equal(t, 1, strings.Count(body, "total_tokens"))
			assert.Equal(t, tc.done, strings.HasSuffix(body, "data: [DONE]\n\n"))
			assert.Equal(t, tc.confirmed, strings.Contains(body, "newapi_billing"), body)
			if tc.after == "data: {" {
				assert.True(t, strings.HasSuffix(body, tc.after))
			}
		})
	}
}

func TestChatBillingBufferLimit(t *testing.T) {
	oldBody, oldStream := constant.MaxRequestBodyMB, constant.StreamScannerMaxBufferMB
	constant.MaxRequestBodyMB, constant.StreamScannerMaxBufferMB = 1, 1
	t.Cleanup(func() { constant.MaxRequestBodyMB, constant.StreamScannerMaxBufferMB = oldBody, oldStream })
	big := strings.Repeat("a", 1<<20)
	for _, stream := range []bool{true, false} {
		c, recorder, info, writer := chatBillingContext(t)
		body := `{"content":"` + big + `"}`
		if stream {
			info.StreamStatus = relaycommon.NewStreamStatus()
			info.StreamStatus.MarkCompleted()
			info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonDone, nil)
			helper.SetEventStreamHeaders(c)
			writer.AllowUsageTail()
			body = "data: " + `{"choices":[],"usage":{}}` + "\n\ndata: " + body + "\n\n"
		} else {
			c.Header("Content-Type", "application/json")
			writer.AllowBillingJSON()
		}
		_, err := c.Writer.WriteString(body[:256])
		require.NoError(t, err)
		assert.Empty(t, recorder.Body.String())
		_, err = c.Writer.WriteString(body[256:])
		require.NoError(t, err)
		assert.Equal(t, len(body), recorder.Body.Len(), "limit releases buffered bytes before settlement")
		if stream {
			helper.Done(c)
			body += "data: [DONE]\n\n"
		}
		writer.Finish(c, chatDisplay(true), true)
		assert.Equal(t, body, recorder.Body.String())
	}
}

type usageFlushFailure struct {
	gin.ResponseWriter
	recorder *httptest.ResponseRecorder
}

func (w usageFlushFailure) FlushError() error {
	if strings.Contains(w.recorder.Body.String(), `"usage":{"prompt_tokens"`) {
		return io.ErrClosedPipe
	}
	return nil
}

func TestChatBillingConvertedUsageFailureStaysSynchronous(t *testing.T) {
	old := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = old })
	const body = `data: {"type":"response.output_text.delta","delta":"text"}

data: {"type":"response.completed","response":{"status":"completed","model":"test-model","usage":{"input_tokens":35,"output_tokens":15,"total_tokens":50}}}

data: [DONE]

`
	for _, enabled := range []bool{false, true} {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		c.Set(common.RequestIdKey, "converted")
		info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: "test-model"}, IsStream: true, RelayFormat: types.RelayFormatOpenAI, ShouldIncludeUsage: true, DisablePing: true}
		c.Writer = usageFlushFailure{c.Writer, recorder}
		var writer *helper.ChatBillingWriter
		if enabled {
			writer = helper.BeginChatBilling(c, info)
		}
		_, apiErr := openai.OaiResponsesToChatStreamHandler(c, info, &http.Response{Body: io.NopCloser(strings.NewReader(body))})
		require.NotNil(t, apiErr)
		assert.ErrorContains(t, apiErr, io.ErrClosedPipe.Error())
		assert.Contains(t, recorder.Body.String(), `"prompt_tokens":35`)
		if writer != nil {
			writer.Finish(c, chatDisplay(true), false)
		}
		assert.NotContains(t, recorder.Body.String(), "[DONE]")
		assert.NotContains(t, recorder.Body.String(), "newapi_billing")
	}
}
