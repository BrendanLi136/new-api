package controller

import (
	"bufio"
	"context"
	"errors"
	"io"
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
	"github.com/QuantumNous/new-api/relay/channel"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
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
				if tc.off || tc.playground {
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
