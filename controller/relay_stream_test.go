package controller

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/relay"
	"github.com/QuantumNous/new-api/relay/channel"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/model_setting"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/setting/request_plugin_setting"
	"github.com/QuantumNous/new-api/setting/system_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestRelayKeepAliveDuringImagePreparation(t *testing.T) {
	settings := operation_setting.GetGeneralSetting()
	previousEnabled, previousInterval := settings.PingIntervalEnabled, settings.PingIntervalSeconds
	previousCount, previousMedia := constant.CountToken, constant.GetMediaToken
	fetchSettings := system_setting.GetFetchSetting()
	previousFetchSettings := *fetchSettings
	fetchSettings.AllowPrivateIp = true
	fetchSettings.AllowedPorts = []string{"1-65535"}
	settings.PingIntervalEnabled, settings.PingIntervalSeconds = true, 1
	constant.CountToken, constant.GetMediaToken = true, true
	t.Cleanup(func() {
		settings.PingIntervalEnabled, settings.PingIntervalSeconds = previousEnabled, previousInterval
		constant.CountToken, constant.GetMediaToken = previousCount, previousMedia
		*fetchSettings = previousFetchSettings
	})
	service.InitHttpClient()

	imageRequested := make(chan struct{})
	releaseImage := make(chan struct{})
	var releaseOnce sync.Once
	imageServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(imageRequested)
		<-releaseImage
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer imageServer.Close()
	engine := gin.New()
	engine.POST("/v1/messages", func(c *gin.Context) {
		common.SetContextKey(c, constant.ContextKeyOriginalModel, "claude-sonnet-4-20250514")
		Relay(c, types.RelayFormatClaude)
	})
	gateway := httptest.NewServer(engine)
	defer gateway.Close()
	defer releaseOnce.Do(func() { close(releaseImage) })

	body := `{"model":"claude-sonnet-4-20250514","max_tokens":16,"stream":true,"messages":[{"role":"user","content":[{"type":"image","source":{"type":"url","url":"` + imageServer.URL + `"}}]}]}`
	client := &http.Client{Timeout: 4 * time.Second}
	response, err := client.Post(gateway.URL+"/v1/messages", "application/json", strings.NewReader(body))
	require.NoError(t, err, "the gateway must send keepalive while its image download is blocked")
	defer response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, "text/event-stream", response.Header.Get("Content-Type"))
	reader := bufio.NewReader(response.Body)
	for range 2 {
		line, readErr := reader.ReadString('\n')
		require.NoError(t, readErr)
		require.Equal(t, ": PING\n", line)
		line, readErr = reader.ReadString('\n')
		require.NoError(t, readErr)
		require.Equal(t, "\n", line)
	}
	select {
	case <-imageRequested:
	default:
		t.Fatal("the request never reached image preparation")
	}
	releaseOnce.Do(func() { close(releaseImage) })
	remaining, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Contains(t, string(remaining), "event: error\n")
	require.Contains(t, string(remaining), `"type":"error"`)
	require.Contains(t, string(remaining), "data: ")
}

func TestRelayKeepAliveAcrossUpstreamRetries(t *testing.T) {
	settings := operation_setting.GetGeneralSetting()
	previousEnabled, previousInterval := settings.PingIntervalEnabled, settings.PingIntervalSeconds
	settings.PingIntervalEnabled, settings.PingIntervalSeconds = true, 1
	t.Cleanup(func() {
		settings.PingIntervalEnabled, settings.PingIntervalSeconds = previousEnabled, previousInterval
	})
	service.InitHttpClient()
	var attempts atomic.Int32
	retryStarted, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		close(retryStarted)
		select {
		case <-release:
			_, _ = io.WriteString(w, "data: ok\n\n")
		case <-r.Context().Done():
		}
	}))
	defer upstream.Close()
	engine := gin.New()
	engine.POST("/v1/messages", func(c *gin.Context) {
		stop := helper.StartStreamKeepAlive(c, 10*time.Millisecond)
		defer stop()
		if !assert.NoError(t, http.NewResponseController(c.Writer).SetWriteDeadline(time.Now().Add(5*time.Second))) {
			return
		}
		info := &relaycommon.RelayInfo{IsStream: true, ChannelMeta: &relaycommon.ChannelMeta{}}
		for range 2 {
			request, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, upstream.URL, strings.NewReader("{}"))
			if !assert.NoError(t, err) {
				return
			}
			response, err := channel.DoRequest(c, request, info)
			if !assert.NoError(t, err) {
				return
			}
			if response.StatusCode == http.StatusTooManyRequests {
				response.Body.Close()
				continue
			}
			_, _ = io.Copy(c.Writer, response.Body)
			response.Body.Close()
		}
	})
	gateway := httptest.NewServer(engine)
	defer gateway.Close()
	defer releaseOnce.Do(func() { close(release) })
	client := &http.Client{Timeout: 4 * time.Second}
	response, err := client.Post(gateway.URL+"/v1/messages", "application/json", strings.NewReader("{}"))
	require.NoError(t, err)
	defer response.Body.Close()
	select {
	case <-retryStarted:
	case <-time.After(time.Second):
		t.Fatal("the upstream retry did not start")
	}
	reader := bufio.NewReader(response.Body)
	for range 2 {
		line, readErr := reader.ReadString('\n')
		require.NoError(t, readErr)
		require.Equal(t, ": PING\n", line)
		line, readErr = reader.ReadString('\n')
		require.NoError(t, readErr)
		require.Equal(t, "\n", line)
	}
	releaseOnce.Do(func() { close(release) })
	body, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Contains(t, string(body), "data: ok\n\n")
	require.Equal(t, int32(2), attempts.Load())
}

func TestRelayKeepAlivePreservesValidationErrors(t *testing.T) {
	settings := operation_setting.GetGeneralSetting()
	previousEnabled := settings.PingIntervalEnabled
	settings.PingIntervalEnabled = true
	t.Cleanup(func() { settings.PingIntervalEnabled = previousEnabled })
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-20250514","stream":true}`))
	c.Request.Header.Set("Content-Type", "application/json")
	Relay(c, types.RelayFormatClaude)
	require.Equal(t, http.StatusBadRequest, recorder.Code)
	require.Contains(t, recorder.Header().Get("Content-Type"), "application/json")
	require.NotContains(t, recorder.Body.String(), ": PING")
}

func TestStreamKeepAlivePreservesFastHTTPFailures(t *testing.T) {
	settings := operation_setting.GetGeneralSetting()
	previousEnabled, previousInterval := settings.PingIntervalEnabled, settings.PingIntervalSeconds
	settings.PingIntervalEnabled, settings.PingIntervalSeconds = true, 60
	t.Cleanup(func() {
		settings.PingIntervalEnabled, settings.PingIntervalSeconds = previousEnabled, previousInterval
	})
	service.InitHttpClient()
	for _, status := range []int{http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden, http.StatusTooManyRequests} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"error":"request rejected"}`)
			}))
			defer upstream.Close()
			engine := gin.New()
			engine.POST("/v1/messages", func(c *gin.Context) {
				stop := helper.StartStreamKeepAlive(c, time.Minute)
				defer stop()
				request, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, upstream.URL, strings.NewReader("{}"))
				if !assert.NoError(t, err) {
					return
				}
				info := &relaycommon.RelayInfo{IsStream: true, ChannelMeta: &relaycommon.ChannelMeta{}}
				response, err := channel.DoRequest(c, request, info)
				if !assert.NoError(t, err) {
					return
				}
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				if assert.NoError(t, err) {
					c.Header("Content-Type", "application/json")
					c.Data(response.StatusCode, "application/json", body)
				}
			})
			gateway := httptest.NewServer(engine)
			defer gateway.Close()
			client := &http.Client{Timeout: 4 * time.Second}
			response, err := client.Post(gateway.URL+"/v1/messages", "application/json", strings.NewReader("{}"))
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, status, response.StatusCode)
			require.Equal(t, "application/json", response.Header.Get("Content-Type"))
			require.JSONEq(t, `{"error":"request rejected"}`, string(body))
		})
	}
}

func TestRelayKeepAliveHonorsStreamSettings(t *testing.T) {
	settings := operation_setting.GetGeneralSetting()
	previousEnabled := settings.PingIntervalEnabled
	previousCount, previousMedia, previousNonStreamMedia := constant.CountToken, constant.GetMediaToken, constant.GetMediaTokenNotStream
	constant.CountToken, constant.GetMediaToken, constant.GetMediaTokenNotStream = true, true, true
	t.Cleanup(func() {
		settings.PingIntervalEnabled = previousEnabled
		constant.CountToken, constant.GetMediaToken, constant.GetMediaTokenNotStream = previousCount, previousMedia, previousNonStreamMedia
	})
	for _, test := range []struct {
		name    string
		enabled bool
		stream  bool
	}{
		{name: "ping disabled", enabled: false, stream: true},
		{name: "non-streaming", enabled: true, stream: false},
		{name: "fast streaming failure", enabled: true, stream: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			settings.PingIntervalEnabled = test.enabled
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			body := `{"model":"claude-sonnet-4-20250514","max_tokens":16,"stream":` + strconv.FormatBool(test.stream) + `,"messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"!"}}]}]}`
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
			c.Request.Header.Set("Content-Type", "application/json")
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "claude-sonnet-4-20250514")
			Relay(c, types.RelayFormatClaude)
			require.Equal(t, http.StatusInternalServerError, recorder.Code)
			require.Contains(t, recorder.Header().Get("Content-Type"), "application/json")
			require.NotContains(t, recorder.Body.String(), ": PING")
			var response map[string]any
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			require.Equal(t, "error", response["type"])
		})
	}
}

func TestRelayStreamErrorAfterKeepAlive(t *testing.T) {
	for _, format := range []types.RelayFormat{types.RelayFormatClaude, types.RelayFormatOpenAI} {
		t.Run(string(format), func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequest(http.MethodPost, "/stream", nil)
			helper.SetEventStreamHeaders(c)
			require.NoError(t, helper.PingData(c))
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, "https://provider.example")
			common.SetContextKey(c, constant.ContextKeyUpstreamRequestOrigin, "https://provider.example")
			apiError := types.NewErrorWithStatusCode(errors.New("upstream rejected input at https://provider.example/v1/messages"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
			helper.StreamErrorData(c, format, apiError)
			require.Equal(t, http.StatusOK, recorder.Code)
			require.Equal(t, "text/event-stream", recorder.Header().Get("Content-Type"))
			require.Contains(t, recorder.Body.String(), "upstream rejected input")
			require.NotContains(t, recorder.Body.String(), "provider.example")
			status, ok := common.GetContextKeyType[*relaycommon.StreamStatus](c, constant.ContextKeyResponseStreamStatus)
			require.True(t, ok)
			require.True(t, status.ResponseFailed(), "stream errors must not consume the successful-request rate limit")
			require.Equal(t, http.StatusBadRequest, status.OutcomeSnapshot().ErrorStatus)
			if format == types.RelayFormatClaude {
				require.Contains(t, recorder.Body.String(), "event: error\n")
			} else {
				require.Contains(t, recorder.Body.String(), "data: [DONE]")
			}
		})
	}
}

func TestStreamKeepAliveCancellation(t *testing.T) {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	requestContext, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Request = httptest.NewRequest(http.MethodPost, "/stream", nil).WithContext(requestContext)
	stop := helper.StartStreamKeepAlive(c, time.Hour)
	cancel()
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("keepalive did not stop after client cancellation")
	}
	_, err := c.Writer.WriteString("data: done\n\n")
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(recorder.Body.String(), "data: done\n\n"))
}

type failedChatDelivery struct {
	gin.ResponseWriter
	attempts []string
}

func (w *failedChatDelivery) Write(body []byte) (int, error) {
	w.attempts = append(w.attempts, string(body))
	return 0, io.ErrClosedPipe
}

// Exercise the real client route, reply checks, one settlement and the report
// hook together. Only the upstream and report destination are local fixtures.
func TestChatBillingRelay(t *testing.T) {
	db := setupTaskBillingDatabase(t)
	service.InitHttpClient()
	require.NoError(t, i18n.Init())
	display := enableResponseBilling(t)
	const modelName = "response-billing-test"
	withTieredBillingConfig(t, map[string]string{modelName: "tiered_expr"}, map[string]string{modelName: `tier("request", fixed(0.0001))`})
	policy := &model_setting.GetGlobalSettings().ChatCompletionsToResponsesPolicy
	grok := model_setting.GetGrokSettings()
	previousGrok := *grok
	grok.ViolationDeductionEnabled, grok.ViolationDeductionAmount = true, 0.00004
	previousPlugins, err := common.Marshal(request_plugin_setting.GetInstances())
	require.NoError(t, err)
	oldPolicy, oldTimeout, oldRetries, oldLog := *policy, constant.StreamingTimeout, common.RetryTimes, constant.ErrorLogEnabled
	constant.StreamingTimeout, common.RetryTimes, constant.ErrorLogEnabled = 30, 0, false
	t.Cleanup(func() {
		*policy, constant.StreamingTimeout, common.RetryTimes, constant.ErrorLogEnabled = oldPolicy, oldTimeout, oldRetries, oldLog
		*grok = previousGrok
		require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{request_plugin_setting.InstancesOption: string(previousPlugins)}))
	})
	const chat = `{"id":"chat-test","object":"chat.completion","model":"response-billing-test","created":1700000000,"choices":[{"index":0,"message":{"role":"assistant","content":"secret"},"finish_reason":"stop"}],"usage":{"prompt_tokens":35,"completion_tokens":15,"total_tokens":50},"newapi_billing":"upstream"}`
	const response = `{"id":"resp-test","model":"response-billing-test","created_at":1700000000,"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"secret"}]}],"usage":{"input_tokens":35,"output_tokens":15,"total_tokens":50}}`
	const stream = `data: {"id":"chat-test","object":"chat.completion.chunk","created":1700000000,"model":"response-billing-test","choices":[{"index":0,"delta":{"role":"assistant","content":"secret"}}]}

data: {"id":"chat-test","object":"chat.completion.chunk","created":1700000000,"model":"response-billing-test","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: {"id":"chat-test","object":"chat.completion.chunk","created":1700000000,"model":"response-billing-test","choices":[],"usage":{"prompt_tokens":35,"completion_tokens":15,"total_tokens":50}}

data: [DONE]

`
	const converted = `data: {"type":"response.output_text.delta","delta":"secret"}

data: {"type":"response.completed","response":` + response + "}\n\n"
	plugin, err := jsplugin.DefaultRegistry.Register(`export const meta={apiVersion:1,key:"rb-report",name:"Reply",version:"1.0.0",author:{name:"Test"},configSchema:{type:"object",properties:{url:{type:"string",format:"url",title:"URL"}}}};
export function reply(ctx,res) {
  if(ctx.config.reject) return {action:"stop",code:"reply.blocked",message:"blocked"};
  const mask=[];
  for(const out of res.outputs) {
    const start=out.text.indexOf("secret");
    if(start>=0) mask.push({index:out.index,start,end:start+6,category:"word"});
  }
  return {action:"continue",mask,hold:res.stream?2:0};
}
export function report(ctx,record){utils.fetch({url:ctx.config.url,method:"POST",body:JSON.stringify(record)});}
`, jsplugin.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = jsplugin.DefaultRegistry.Unregister(plugin.Meta.Key) })
	reporter, err := jsplugin.DefaultRegistry.Register(`export const meta={apiVersion:1,key:"rb-capture",name:"Report",version:"1.0.0",author:{name:"Test"},configSchema:{type:"object",properties:{url:{type:"string",format:"url",title:"URL"}}}};
export function report(ctx,record){utils.fetch({url:ctx.config.url,method:"POST",body:JSON.stringify(record)});}`, jsplugin.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = jsplugin.DefaultRegistry.Unregister(reporter.Meta.Key) })
	// The original fits in the 1 MiB report buffer. The rewritten body does not.
	large := strings.Replace(chat, "secret", strings.Repeat("x", (1<<20)-len(chat)), 1)
	for index, tc := range []struct {
		name, body                                              string
		stream, viaResponses, upstreamStream, off, writeFailure bool
		reply, reportOnly, reject, logsOff, logFailure          bool
		upstreamError, invalid, insufficient, playground        bool
		fee                                                     int
	}{
		{name: "switch off", body: chat, off: true},
		{name: "playground", body: chat, playground: true},
		{name: "ordinary JSON", body: chat},
		{name: "delivery fails after settlement", body: chat, writeFailure: true},
		{name: "report only stream", body: stream, stream: true, upstreamStream: true, reportOnly: true},
		{name: "report truncated by billing", body: large, reportOnly: true},
		{name: "log storage failure", body: chat, logFailure: true, reportOnly: true},
		{name: "masked JSON without logs", body: chat, reply: true, logsOff: true},
		{name: "rejected JSON", body: chat, reply: true, reject: true},
		{name: "held and masked stream", body: stream, stream: true, upstreamStream: true, reply: true},
		{name: "rejected stream", body: stream, stream: true, upstreamStream: true, reply: true, reject: true},
		{name: "responses JSON", body: response, viaResponses: true},
		{name: "buffered responses", body: converted, viaResponses: true, upstreamStream: true},
		{name: "converted events", body: converted, viaResponses: true, upstreamStream: true, stream: true},
		{name: "unwritten JSON error after preparation", body: `{"error":{"message":"bad answer","type":"invalid_request_error"}}`, upstreamError: true},
		{name: "violation fee and refund", body: `{"error":{"message":"Content violates usage guidelines","type":"invalid_request_error"}}`, upstreamError: true, fee: 20},
		{name: "invalid request", invalid: true},
		{name: "precharge rejected", insufficient: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			display.Enabled = !tc.off
			common.LogConsumeEnabled = !tc.logsOff
			*policy = model_setting.ChatCompletionsToResponsesPolicy{Enabled: tc.viaResponses, AllChannels: true, ModelPatterns: []string{"^response-billing-test$"}}
			reports := make(chan string, 2)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/report" {
					body, _ := io.ReadAll(r.Body)
					reports <- string(body)
					_, _ = io.WriteString(w, "{}")
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if tc.upstreamStream {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				if tc.upstreamError {
					w.WriteHeader(http.StatusBadRequest)
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer upstream.Close()
			instances := "[]"
			if tc.reply || tc.reportOnly {
				key := plugin.Meta.Key
				if tc.reportOnly {
					key = reporter.Meta.Key
				}
				instances = `[{"id":"inspect","name":"Inspect","plugin":"` + key + `","enabled":true,"global":true,"config":{"url":"` + upstream.URL + `/report","reject":` + strconv.FormatBool(tc.reject) + `}}]`
			}
			require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{request_plugin_setting.InstancesOption: instances}))
			suffix := strconv.Itoa(index)
			balance := 1000000
			if tc.insufficient {
				balance = 1
			}
			user := model.User{Username: "rb_" + suffix, AffCode: "rb" + suffix, Quota: balance, Group: "default", Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: "test-chat-" + suffix, Name: "client", RemainQuota: balance, Status: common.TokenStatusEnabled}
			require.NoError(t, db.Create(&token).Error)
			ch := model.Channel{Type: constant.ChannelTypeOpenAI, Name: "chat", Key: "test-key", Status: common.ChannelStatusEnabled, Models: modelName, BaseURL: &upstream.URL, Group: "default"}
			require.NoError(t, db.Create(&ch).Error)
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			request := `{"model":"response-billing-test","stream":` + strconv.FormatBool(tc.stream) + `,"messages":[{"role":"user","content":"hello"}]}`
			if tc.invalid {
				request = `{"model":"response-billing-test","messages":[]}`
			}
			path := "/v1/chat/completions"
			if tc.playground {
				path = "/pg/chat/completions"
			}
			c.Request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(request))
			c.Request.Header.Set("Content-Type", "application/json")
			c.Set(common.RequestIdKey, "submit-"+suffix)
			c.Header(common.RequestIdKey, "submit-"+suffix)
			common.SetContextKey(c, constant.ContextKeyUserId, user.Id)
			common.SetContextKey(c, constant.ContextKeyUserQuota, user.Quota)
			common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
			common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
			common.SetContextKey(c, constant.ContextKeyTokenGroup, "default")
			common.SetContextKey(c, constant.ContextKeyTokenId, token.Id)
			common.SetContextKey(c, constant.ContextKeyTokenKey, token.Key)
			common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{BillingPreference: "wallet_only"})
			require.Nil(t, middleware.SetupContextForSelectedChannel(c, &ch, modelName))
			var failed *failedChatDelivery
			if tc.writeFailure {
				failed = &failedChatDelivery{ResponseWriter: c.Writer}
				c.Writer = failed
			}
			if tc.logFailure {
				model.LOG_DB = db.Session(&gorm.Session{NewDB: true})
				_ = model.LOG_DB.AddError(errors.New("consume log unavailable"))
				t.Cleanup(func() { model.LOG_DB = db })
			}
			Relay(c, types.RelayFormatOpenAI)
			body := recorder.Body.String()
			if tc.writeFailure {
				require.Len(t, failed.attempts, 1, "a transport failure cannot cause another response")
				assert.Empty(t, body)
				body = failed.attempts[0]
			}
			if tc.invalid || tc.insufficient {
				status := http.StatusBadRequest
				if tc.insufficient {
					status = http.StatusForbidden
				}
				assert.Equal(t, status, recorder.Code, body)
				assert.True(t, ojson.Get(body, "error").Exists())
				assert.NotContains(t, body, "newapi_billing")
				require.NoError(t, db.First(&user, user.Id).Error)
				require.NoError(t, db.First(&token, token.Id).Error)
				assert.Equal(t, balance, user.Quota)
				assert.Equal(t, balance, token.RemainQuota)
				return
			}
			if tc.upstreamError {
				require.Equal(t, http.StatusBadRequest, recorder.Code, body)
				assert.True(t, ojson.Get(body, "error").Exists())
				assert.JSONEq(t, `{"request_id":"submit-`+suffix+`","settlement":"pending","amount_cny":null}`, ojson.Get(body, "newapi_billing").Raw)
				require.EventuallyWithT(t, func(check *assert.CollectT) {
					var wallet model.User
					var client model.Token
					require.NoError(check, db.First(&wallet, user.Id).Error)
					require.NoError(check, db.First(&client, token.Id).Error)
					assert.Equal(check, balance-tc.fee, wallet.Quota)
					assert.Equal(check, tc.fee, wallet.UsedQuota)
					assert.Equal(check, balance-tc.fee, client.RemainQuota)
				}, 3*time.Second, 10*time.Millisecond)
				return
			}
			if tc.reject {
				assert.NotContains(t, body, "newapi_billing")
				assert.Contains(t, body, "reply.blocked")
			} else {
				require.Equal(t, 200, recorder.Code, body)
				if tc.off {
					assert.Equal(t, chat, body)
				} else {
					assert.NotContains(t, body, "upstream")
					assert.Equal(t, 1, strings.Count(body, `"newapi_billing"`), body)
					assert.Contains(t, body, `"amount_cny":"0.000730"`)
					assert.Contains(t, body, `"request_id":"submit-`+suffix+`"`)
				}
				if tc.reply {
					assert.Contains(t, body, "***")
				}
			}
			if tc.stream {
				assert.Equal(t, 1, strings.Count(body, "[DONE]"), body)
			} else {
				assert.Contains(t, recorder.Result().Header.Get("Content-Type"), "application/json")
				assert.Equal(t, strconv.Itoa(len(body)), recorder.Result().Header.Get("Content-Length"))
			}
			if tc.reply || tc.reportOnly {
				if tc.reply {
					assert.NotContains(t, body, "secret")
				}
				select {
				case report := <-reports:
					assert.EqualValues(t, 50, ojson.Get(report, "cost.quota").Int())
					assert.EqualValues(t, len(body), ojson.Get(report, "response.bytes").Int())
					if tc.reply {
						assert.NotContains(t, ojson.Get(report, "response").Raw, "secret")
					}
					truncated := len(body) > 1<<20
					assert.Equal(t, truncated, ojson.Get(report, "response.truncated").Bool())
					assert.Equal(t, !tc.reject && !truncated, strings.Contains(ojson.Get(report, "response").Raw, "newapi_billing"))
					if truncated {
						assert.False(t, ojson.Get(report, "response.body").Exists())
					} else if !tc.stream {
						assert.JSONEq(t, body, ojson.Get(report, "response.body").Raw)
					}
				case <-time.After(4 * time.Second):
					t.Fatal("report missing")
				}
			}
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			require.NoError(t, db.First(&ch, ch.Id).Error)
			assert.Equal(t, balance-50, user.Quota)
			assert.Equal(t, 50, user.UsedQuota)
			assert.Equal(t, 1, user.RequestCount)
			if tc.playground {
				assert.Equal(t, balance, token.RemainQuota)
			} else {
				assert.Equal(t, balance-50, token.RemainQuota)
			}
			assert.EqualValues(t, 50, ch.UsedQuota)
			var logs []model.Log
			require.NoError(t, db.Where("user_id = ? AND type = ?", user.Id, model.LogTypeConsume).Find(&logs).Error)
			if tc.logsOff || tc.logFailure {
				assert.Empty(t, logs)
			} else {
				require.Len(t, logs, 1)
				assert.Equal(t, 50, logs[0].Quota)
				assert.Equal(t, 35, logs[0].PromptTokens)
				assert.Equal(t, 15, logs[0].CompletionTokens)
			}
		})
	}
}

func TestRelayBillingMidjourney(t *testing.T) {
	db := setupTaskBillingDatabase(t)
	enableResponseBilling(t)
	user := model.User{Username: "mj-billing", Quota: 10000, Group: "default", Status: common.UserStatusEnabled}
	require.NoError(t, db.Create(&user).Error)
	token := model.Token{UserId: user.Id, Key: "mj-test-token", Name: "client", RemainQuota: 10000, Status: common.TokenStatusEnabled}
	require.NoError(t, db.Create(&token).Error)
	ch := model.Channel{Type: constant.ChannelTypeOpenAI, Name: "mj", Group: "default", Key: "test-key"}
	require.NoError(t, db.Create(&ch).Error)
	info := &relaycommon.RelayInfo{UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, UserQuota: user.Quota, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: ch.Id}}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set(common.RequestIdKey, "mj-submit")
	c.Set("id", user.Id)
	c.Set("token_id", token.Id)
	task := &model.Midjourney{UserId: user.Id, MjId: "mj-public", ChannelId: ch.Id, Action: "IMAGINE"}
	prepared, err := service.PrepareMidjourneyTaskBilling(info, task, 50, true)
	require.NoError(t, err)
	require.True(t, prepared)
	require.NoError(t, task.Insert())
	stale := *task
	billed, err := service.SettleMidjourneyTaskBilling(c, info, task, prepared)
	require.NoError(t, err)
	require.True(t, billed)
	view := service.MidjourneyResponseBilling(c, task)
	require.NotNil(t, view)
	assert.Equal(t, "pending", view.Settlement)
	assert.Nil(t, view.AmountCNY)
	query := func(tokenID int, batch bool) string {
		rec := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(rec)
		ctx.Set("id", user.Id)
		ctx.Set("token_id", tokenID)
		ctx.Set(common.RequestIdKey, "mj-query")
		ctx.Params = gin.Params{{Key: "id", Value: task.MjId}}
		mode := relayconstant.RelayModeMidjourneyTaskFetch
		ctx.Request = httptest.NewRequest(http.MethodGet, "/mj/task/mj-public/fetch", nil)
		if batch {
			mode = relayconstant.RelayModeMidjourneyTaskFetchByCondition
			ctx.Request = httptest.NewRequest(http.MethodPost, "/mj/task/list-by-condition", strings.NewReader(`{"ids":["mj-public"]}`))
			ctx.Request.Header.Set("Content-Type", "application/json")
		}
		require.Nil(t, relay.RelayMidjourneyTask(ctx, mode))
		assert.NotContains(t, rec.Body.String(), "quota_per_unit")
		if tokenID == token.Id {
			assert.Equal(t, "private, no-store", rec.Result().Header.Get("Cache-Control"))
		}
		return rec.Body.String()
	}
	stale.Progress, stale.Status = "100%", "SUCCESS"
	won, err := stale.UpdateWithStatus("")
	require.NoError(t, err)
	require.True(t, won)
	assert.JSONEq(t, `{"task_id":"mj-public","request_id":"mj-submit","settlement":"settled","amount_cny":"0.000730"}`, ojson.Get(query(token.Id, false), "newapi_billing").Raw)
	assert.Equal(t, "0.000730", ojson.Get(query(token.Id, true), "0.newapi_billing.amount_cny").Str)
	assert.NotContains(t, query(token.Id+1, false), "newapi_billing")
	assert.NotContains(t, query(token.Id+1, true), "newapi_billing")
	stale.Status = "FAILURE"
	require.NoError(t, stale.Update())
	assert.Equal(t, "pending", ojson.Get(query(token.Id, false), "newapi_billing.settlement").Str)
	require.NoError(t, db.First(task, task.Id).Error)
	model.UpdateUserUsedQuotaAndRequestCount(user.Id, 50)
	model.UpdateChannelUsedQuota(ch.Id, 50)
	require.True(t, service.RefundMidjourneyQuota(t.Context(), task, "test"))
	assert.Equal(t, "0.000000", ojson.Get(query(token.Id, false), "newapi_billing.amount_cny").Str)
	require.NoError(t, db.First(&user, user.Id).Error)
	require.NoError(t, db.First(&token, token.Id).Error)
	assert.Equal(t, 10000, user.Quota)
	assert.Equal(t, 10000, token.RemainQuota)
}

// Exercise the actual HTTP dispatch and settlement against a local upstream.
// Each protocol returns a different native body for the same fixed price.
func TestRelayProtocolBilling(t *testing.T) {
	db := setupTaskBillingDatabase(t)
	service.InitHttpClient()
	require.NoError(t, i18n.Init())
	enableResponseBilling(t)
	const name = "rb-test"
	originalPrice := operation_setting.GetToolPrice(dto.BuildInToolWebSearchPreview)
	operation_setting.SetToolPriceForTest(dto.BuildInToolWebSearchPreview, 10)
	t.Cleanup(func() { operation_setting.SetToolPriceForTest(dto.BuildInToolWebSearchPreview, originalPrice) })
	withTieredBillingConfig(t, map[string]string{name: "tiered_expr"}, map[string]string{name: `tier("request", fixed(0.0001))`})
	oldCount, oldRetry, oldTimeout := constant.CountToken, common.RetryTimes, constant.StreamingTimeout
	constant.CountToken, common.RetryTimes, constant.StreamingTimeout = false, 0, 30
	t.Cleanup(func() {
		constant.CountToken, common.RetryTimes, constant.StreamingTimeout = oldCount, oldRetry, oldTimeout
	})
	const answer = `{"id":"resp_1","object":"response","model":"rb-test","status":"completed","output":[],"usage":{"input_tokens":35,"output_tokens":15,"total_tokens":50}}`
	const message = `{"type":"message","id":"msg_1","role":"assistant","model":"rb-test","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":35,"output_tokens":15}}`
	const generated = `{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":35,"candidatesTokenCount":15,"totalTokenCount":50}}`
	const image = `{"created":123,"data":[{"url":"https://test.invalid/i"},{"b64_json":"eA=="},{"revised_prompt":"ignored"}]}`
	const completion = `{"id":"cmpl_1","object":"text_completion","created":123,"model":"rb-test","choices":[{"text":"ok","index":0,"finish_reason":"stop"}],"usage":{"prompt_tokens":35,"completion_tokens":15,"total_tokens":50}}`
	const content = `"contents":[{"role":"user","parts":[{"text":"hello"}]}]`
	const prompt = `"messages":[{"role":"user","content":"hello"}],"max_tokens":12`
	const geminiPath = "/v1beta/models/rb-test:"
	const vector = `{"object":"list","data":[{"embedding":[0.125],"index":0}],"usage":{"prompt_tokens":35,"total_tokens":35}}`
	const imageTokens = `{"created":123,"data":{"b64_json":"eA=="},"usage":{"input_tokens":20,"output_tokens":30,"total_tokens":50}}`
	const audioUsage = `"usage":{"input_tokens":35,"output_tokens":15,"total_tokens":50}`
	for i, tc := range []struct {
		name, path             string
		format                 types.RelayFormat
		channel                int
		fields, body, terminal string
	}{
		{"completions", "/v1/completions", types.RelayFormatOpenAI, constant.ChannelTypeOpenAI, `"prompt":"x"`, completion, ""},
		{"text edit", "/v1/edits", types.RelayFormatOpenAI, constant.ChannelTypeOpenAI, `"input":"helo","instruction":"fix spelling"`, completion, ""},
		{"text stream", "/v1/completions", types.RelayFormatOpenAI, constant.ChannelTypeOpenAI, `"prompt":"x","stream":true`, "data: " + completion + "\n\ndata: [DONE]\n\n", "text_completion"},
		{"responses", "/v1/responses", types.RelayFormatOpenAIResponses, constant.ChannelTypeOpenAI, `"input":"x"`, answer, ""},
		{"responses stream", "/v1/responses", types.RelayFormatOpenAIResponses, constant.ChannelTypeOpenAI, `"input":"x","stream":true`, "data: " + `{"type":"response.completed","response":` + answer + "}\n\n", "response.completed"},
		{"compact", "/v1/responses/compact", types.RelayFormatOpenAIResponsesCompaction, constant.ChannelTypeOpenAI, `"input":"x"`, answer, ""},
		{"claude", "/v1/messages", types.RelayFormatClaude, constant.ChannelTypeAnthropic, prompt, message, ""},
		{"claude stream", "/v1/messages", types.RelayFormatClaude, constant.ChannelTypeAnthropic, prompt + `,"stream":true`, "data: " + `{"type":"message_start","message":` + message + "}\n\ndata: " + `{"type":"message_stop"}` + "\n\n", "message_stop"},
		{"gemini", geminiPath + "generateContent", types.RelayFormatGemini, constant.ChannelTypeGemini, content, generated, ""},
		{"gemini stream", geminiPath + "streamGenerateContent?alt=sse", types.RelayFormatGemini, constant.ChannelTypeGemini, content, "data: " + generated + "\n\n", "finishReason"},
		{"embedding", "/v1/embeddings", types.RelayFormatEmbedding, constant.ChannelTypeOpenAI, `"input":"x"`, vector, ""},
		{"engine embedding", "/v1/engines/rb-test/embeddings", types.RelayFormatEmbedding, constant.ChannelTypeOpenAI, `"input":"x"`, vector, ""},
		{"gemini embed", geminiPath + "embedContent", types.RelayFormatGemini, constant.ChannelTypeGemini, `"content":{"parts":[{"text":"hello"}]}`, `{"embedding":{"values":[0.5]},"usageMetadata":{"promptTokenCount":35,"totalTokenCount":35}}`, ""},
		{"gemini batch embed", geminiPath + "batchEmbedContents", types.RelayFormatGemini, constant.ChannelTypeGemini, `"requests":[{"content":{"parts":[{"text":"hello"}]}}]`, `{"embeddings":[{"values":[0.5]}],"usageMetadata":{"promptTokenCount":35,"totalTokenCount":35}}`, ""},
		{"moderation", "/v1/moderations", types.RelayFormatOpenAI, constant.ChannelTypeOpenAI, `"input":"x"`, `{"id":"mod_1","results":[{"flagged":false}]}`, ""},
		{"rerank", "/v1/rerank", types.RelayFormatRerank, constant.ChannelTypeOpenAI, `"query":"x","documents":["a"]`, `{"results":[{"index":0,"relevance_score":0.5}],"usage":{"total_tokens":35}}`, ""},
		{"search", "/v1/tools/search", types.RelayFormatDeepSeekTools, constant.ChannelTypeNewAPI, `"query":"hi"`, `{"results":[{"title":"result"}]}`, ""},
		{"fetch", "/v1/tools/fetch", types.RelayFormatDeepSeekTools, constant.ChannelTypeNewAPI, `"url":"https://test.invalid"`, `{"content":"result"}`, ""},
		{"alpha search", "/v1/alpha/search", types.RelayFormatOpenAIAlphaSearch, constant.ChannelTypeNewAPI, `"query":"x"`, `{"results":[]}`, ""},
		{"generate", "/v1/images/generations", types.RelayFormatOpenAIImage, constant.ChannelTypeOpenAI, `"prompt":"x","n":2`, image, ""},
		{"image tokens", "/v1/images/generations", types.RelayFormatOpenAIImage, constant.ChannelTypeOpenAI, `"prompt":"x","n":1`, imageTokens, ""},
		{"per image refund", "/v1/images/generations", types.RelayFormatOpenAIImage, constant.ChannelTypeOpenAI, `"prompt":"x","n":3`, image, ""},
		{"per image extra", "/v1/images/edits", types.RelayFormatOpenAIImage, constant.ChannelTypeOpenAI, `"prompt":"x","image":"https://test.invalid/p","n":1,"stream":true`, "data: " + `{"type":"image_edit.completed","b64_json":"YQ=="}` + "\n\ndata: " + `{"type":"image_edit.completed","b64_json":"Yg=="}` + "\n\ndata: [DONE]\n\n", "image_edit.completed"},
		{"edit", "/v1/images/edits", types.RelayFormatOpenAIImage, constant.ChannelTypeOpenAI, `"prompt":"x","image":"https://test.invalid/p","n":2`, image, ""},
		{"image JSON to stream", "/v1/images/generations", types.RelayFormatOpenAIImage, constant.ChannelTypeOpenAI, `"prompt":"x","stream":true,"n":2`, image, "image_generation.completed"},
		{"image event stream", "/v1/images/generations", types.RelayFormatOpenAIImage, constant.ChannelTypeOpenAI, `"prompt":"x","stream":true,"n":2`, "data: " + `{"type":"image_generation.completed","b64_json":"eA=="}` + "\n\ndata: [DONE]\n\n", "image_generation.completed"},
		{"speech", "/v1/audio/speech", types.RelayFormatOpenAIAudio, constant.ChannelTypeOpenAI, `"input":"x","voice":"echo","response_format":"pcm"`, "\x00\x01\x02\xff", ""},
		{"speech stream", "/v1/audio/speech", types.RelayFormatOpenAIAudio, constant.ChannelTypeOpenAI, `"input":"x","voice":"echo","stream_format":"sse"`, "data: " + `{"type":"speech.audio.delta","audio":"YQ=="}` + "\n\ndata: " + `{"type":"speech.audio.done",` + audioUsage + "}\n\n", "speech.audio.done"},
		{"transcription", "/v1/audio/transcriptions", types.RelayFormatOpenAIAudio, constant.ChannelTypeOpenAI, "json", `{"text":"hello",` + audioUsage + "}", ""},
		{"translated subtitle", "/v1/audio/translations", types.RelayFormatOpenAIAudio, constant.ChannelTypeOpenAI, "srt", "1\n00:00:01,000 --> 00:00:02,000\nHello\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if strings.HasPrefix(tc.name, "per image") {
				withTieredBillingConfig(t, map[string]string{name: "tiered_expr"}, map[string]string{name: `tier("image", fixed(0.0001)) * image_count`})
			}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				media := "application/json"
				if strings.HasPrefix(tc.body, "data: ") {
					media = "text/event-stream"
				}
				if tc.name == "speech" {
					media = "audio/pcm"
				}
				if tc.fields == "srt" {
					media = "application/x-subrip"
				}
				if strings.HasSuffix(tc.name, " embed") {
					_, action, _ := strings.Cut(tc.path, ":")
					assert.True(t, strings.HasSuffix(r.URL.Path, ":"+action), r.URL.Path)
				}
				w.Header().Set("Content-Type", media)
				w.Header().Set(service.ResponseBillingHeader, "forged")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer upstream.Close()
			id := strconv.Itoa(i)
			user := model.User{Username: "protocol" + id, AffCode: "p" + id, Quota: 1000000, Group: "default", Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: "test-protocol-" + id, Name: "client", RemainQuota: user.Quota, Status: common.TokenStatusEnabled}
			require.NoError(t, db.Create(&token).Error)
			ch := model.Channel{Type: tc.channel, Name: tc.name, Key: "test-key", Status: common.ChannelStatusEnabled, Models: name, BaseURL: &upstream.URL, Group: "default"}
			if strings.HasSuffix(tc.name, " embed") {
				ch.ModelMapping = common.GetPointer(`{"rb-test":"gemini-embedding-001"}`)
			}
			require.NoError(t, db.Create(&ch).Error)
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(`{"model":"rb-test",`+tc.fields+"}"))
			c.Request.Header.Set("Content-Type", "application/json")
			if tc.fields == "json" || tc.fields == "srt" {
				var data bytes.Buffer
				form := multipart.NewWriter(&data)
				require.NoError(t, form.WriteField("model", name))
				require.NoError(t, form.WriteField("response_format", tc.fields))
				part, err := form.CreateFormFile("file", "voice.wav")
				require.NoError(t, err)
				_, err = part.Write([]byte("RIFF\x00\x00\x00\x00WAVE"))
				require.NoError(t, err)
				require.NoError(t, form.Close())
				c.Request = httptest.NewRequest(http.MethodPost, tc.path, &data)
				c.Request.Header.Set("Content-Type", form.FormDataContentType())
			}
			c.Set(common.RequestIdKey, "protocol-"+id)
			common.SetContextKey(c, constant.ContextKeyUserId, user.Id)
			common.SetContextKey(c, constant.ContextKeyUserQuota, user.Quota)
			common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
			common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
			common.SetContextKey(c, constant.ContextKeyTokenGroup, "default")
			common.SetContextKey(c, constant.ContextKeyTokenId, token.Id)
			common.SetContextKey(c, constant.ContextKeyTokenKey, token.Key)
			common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{BillingPreference: "wallet_only"})
			require.Nil(t, middleware.SetupContextForSelectedChannel(c, &ch, name))
			Relay(c, tc.format)
			body := rec.Body.String()
			require.Equal(t, http.StatusOK, rec.Code, body)
			assert.Equal(t, "private, no-store", rec.Result().Header.Get("Cache-Control"))
			var receipt string
			if tc.name == "alpha search" {
				assert.Equal(t, tc.body, body)
				receipt = rec.Result().Trailer.Get(service.ResponseBillingHeader)
			} else if tc.name == "speech" || tc.fields == "srt" {
				assert.Equal(t, tc.body, body)
				receipt = rec.Result().Header.Get(service.ResponseBillingHeader)
			} else {
				assert.Empty(t, rec.Result().Header.Get(service.ResponseBillingHeader))
				require.Equal(t, 1, strings.Count(body, `"newapi_billing"`), body)
				if tc.terminal == "" {
					receipt = ojson.Get(body, "newapi_billing").Raw
				} else {
					assert.NotContains(t, body, "chat.completion.chunk")
					for line := range strings.SplitSeq(body, "\n") {
						if data, ok := strings.CutPrefix(line, "data: "); ok && strings.Contains(data, `"newapi_billing"`) {
							assert.Contains(t, data, tc.terminal)
							receipt = ojson.Get(data, "newapi_billing").Raw
						}
					}
				}
			}
			assert.Equal(t, "protocol-"+id, ojson.Get(receipt, "request_id").Str, body)
			assert.Equal(t, "settled", ojson.Get(receipt, "settlement").Str, body)
			switch {
			case tc.name == "image tokens":
				assert.JSONEq(t, `{"image_count":1,"input_tokens":20,"output_tokens":30}`, ojson.Get(receipt, "usage").Raw)
			case tc.name == "per image extra":
				assert.JSONEq(t, `{"image_count":2}`, ojson.Get(receipt, "usage").Raw)
				assert.Equal(t, 2, strings.Count(body, `"type":"image_edit.completed"`))
			case tc.format == types.RelayFormatOpenAIImage:
				assert.JSONEq(t, `{"image_count":1}`, ojson.Get(receipt, "usage").Raw)
			case tc.name == "transcription" || tc.name == "speech stream":
				assert.JSONEq(t, `{"input_tokens":35,"output_tokens":15}`, ojson.Get(receipt, "usage").Raw)
			}
			var logs []model.Log
			require.NoError(t, db.Where("user_id = ? AND type = ?", user.Id, model.LogTypeConsume).Find(&logs).Error)
			require.Len(t, logs, 1)
			quota := logs[0].Quota
			switch tc.name {
			case "per image extra":
				assert.Equal(t, 100, quota)
			case "alpha search":
				assert.Equal(t, 5050, quota) // Includes the web_search_preview call.
			default:
				assert.Equal(t, 50, quota)
			}
			assert.Equal(t, strconv.FormatFloat(float64(quota)*7.3/500000, 'f', 6, 64), ojson.Get(receipt, "amount_cny").Str)
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			assert.Equal(t, 1000000-quota, user.Quota)
			assert.Equal(t, 1000000-quota, token.RemainQuota)
			assert.Equal(t, quota, user.UsedQuota)
			assert.Equal(t, 1, user.RequestCount)
		})
	}
}
