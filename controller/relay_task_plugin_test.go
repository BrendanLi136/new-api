package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	pluginruntime "github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/relay"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	kitdto "github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/setting/perf_metrics_setting"
	"github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

type taskSubmissionTestBilling struct {
	events     *[]string
	settleErr  error
	reserveErr error
	onSettle   func()
	refunds    int
}

func (b *taskSubmissionTestBilling) Settle(int) error {
	*b.events = append(*b.events, "settle")
	if b.onSettle != nil {
		b.onSettle()
	}
	return b.settleErr
}

func (b *taskSubmissionTestBilling) Refund(*gin.Context) {
	*b.events = append(*b.events, "refund")
	b.refunds++
}

func (b *taskSubmissionTestBilling) NeedsRefund() bool        { return b.refunds == 0 }
func (b *taskSubmissionTestBilling) GetPreConsumedQuota() int { return 0 }
func (b *taskSubmissionTestBilling) Reserve(int) error {
	*b.events = append(*b.events, "reserve")
	return b.reserveErr
}

func (b *taskSubmissionTestBilling) ReserveBeforeSubmit(quota int) error { return b.Reserve(quota) }

func TestPresentTaskSubmissionUsesNativePresenterAfterPersistence(t *testing.T) {
	plugin, err := pluginruntime.CompilePlugin(`
export const meta = {apiVersion:1,key:"presenter-test",name:"Presenter",version:"1.0.0",author:{name:"Test"},models:["model"],fetchMode:"per_task",routes:[{method:"POST",path:"/vendor/jobs",type:"submit",decode:"decode",render:"created"}]};
export const native = {decode:function(ctx){return {kind:"submit",model:"model",requestBody:ctx.body.value};},created:function(ctx,task){return {data:{task_id:task.task_id},upstream:task.data};}};
export function buildSubmitRequest(){return {}} export function parseSubmitResponse(){return {taskId:"upstream"}} export function buildQueryRequest(){return {}} export function parseTaskResult(){return {status:"SUCCESS"}}
`, pluginruntime.Options{})
	require.NoError(t, err)
	priceData := types.PriceData{}
	priceData.AddOtherRatio("seconds", 5)
	task := &model.Task{TaskID: "task_public", SubmitTime: 123}
	task.SetData(map[string]any{"task_id": "upstream_private"})
	outcome := &taskSubmissionOutcome{
		Result:    &relay.TaskSubmitResult{},
		Task:      task,
		RelayInfo: &relaycommon.RelayInfo{PriceData: priceData},
	}
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/vendor/jobs", strings.NewReader(`{"model":"model"}`))
	c.Set(pluginruntime.ContextKeyPinnedRoute, pluginruntime.PinnedRoute{Plugin: plugin, Route: plugin.Meta.Routes[0]})
	c.Set(pluginruntime.ContextKeyRouteRequest, pluginruntime.RouteRequestContext{Path: "/vendor/jobs", Method: http.MethodPost, Body: map[string]any{"kind": "json", "value": map[string]any{"model": "model"}}})

	presentTaskSubmission(c, outcome)

	assert.JSONEq(t, `{
		"data":{"task_id":"task_public"},
		"upstream":{"task_id":"upstream_private"}
	}`, recorder.Body.String())
	assert.JSONEq(t, `{"seconds":5}`, recorder.Header().Get("X-New-Api-Other-Ratios"))
}

// The submit presenter may answer with the vendor's status; a native route that
// already relayed the vendor's event stream gets nothing more.
func TestPresentTaskSubmissionHonorsReplyWrapperAndRelayedStreams(t *testing.T) {
	enableResponseBilling(t)
	plugin, err := pluginruntime.CompilePlugin(`
export const meta = {apiVersion:1,key:"accepted-test",name:"Accepted",version:"1.0.0",author:{name:"Test"},models:["model"],fetchMode:"per_task",routes:[{method:"POST",path:"/vendor/jobs",type:"submit",decode:"decode",render:"created"}]};
export const native = {decode:function(ctx){return {kind:"submit",model:"model",requestBody:ctx.body.value};},created:function(ctx,task){return {__status:202,__body:{id:task.task_id}};}};
export function buildSubmitRequest(){return {}} export function parseSubmitResponse(){return {taskId:"upstream"}} export function buildQueryRequest(){return {}} export function parseTaskResult(){return {status:"SUCCESS"}}
`, pluginruntime.Options{})
	require.NoError(t, err)
	present := func(recorder *httptest.ResponseRecorder, written bool) {
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodPost, "/vendor/jobs", strings.NewReader(`{"model":"model"}`))
		c.Set(pluginruntime.ContextKeyPinnedRoute, pluginruntime.PinnedRoute{Plugin: plugin, Route: plugin.Meta.Routes[0]})
		c.Set(pluginruntime.ContextKeyRouteRequest, pluginruntime.RouteRequestContext{Path: "/vendor/jobs", Method: http.MethodPost, Body: map[string]any{"kind": "json", "value": map[string]any{"model": "model"}}})
		if written {
			service.DeclareBillingTrailer(c.Writer.Header())
			_, _ = c.Writer.WriteString("data: {}\n\n")
		}
		presentTaskSubmission(c, &taskSubmissionOutcome{
			Result: &relay.TaskSubmitResult{}, Task: &model.Task{TaskID: "task_public"}, RelayInfo: &relaycommon.RelayInfo{},
			Billing: &service.ResponseBilling{RequestID: "submit", TaskID: "task_public", Settlement: "pending"},
		})
	}

	accepted := httptest.NewRecorder()
	present(accepted, false)
	assert.Equal(t, http.StatusAccepted, accepted.Code)
	assert.JSONEq(t, `{"id":"task_public","newapi_billing":{"request_id":"submit","task_id":"task_public","settlement":"pending","amount_cny":null}}`, accepted.Body.String())

	streamed := httptest.NewRecorder()
	present(streamed, true)
	assert.Equal(t, "data: {}\n\n", streamed.Body.String())
	assert.JSONEq(t, `{"request_id":"submit","task_id":"task_public","settlement":"pending","amount_cny":null}`, streamed.Result().Trailer.Get(service.ResponseBillingHeader))
}

func TestPresentTaskSubmissionFallbackUsesPersistedPublicID(t *testing.T) {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	outcome := &taskSubmissionOutcome{
		Result:    &relay.TaskSubmitResult{},
		Task:      &model.Task{TaskID: "task_persisted", SubmitTime: 456},
		RelayInfo: &relaycommon.RelayInfo{OriginModelName: "video-model"},
	}

	presentTaskSubmission(c, outcome)

	assert.JSONEq(t, `{
		"id":"task_persisted",
		"task_id":"task_persisted",
		"status":"queued",
		"model":"video-model",
		"created_at":456
	}`, recorder.Body.String())
}

func TestPresentTaskSubmissionUsesHostOpenAIVideoCreateReceipt(t *testing.T) {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Set(pluginruntime.ContextKeyPinnedEndpoint, pluginruntime.PinnedEndpoint{
		Protocol:  "openai_video",
		Operation: pluginruntime.HostProtocolOperation{Name: "create"},
	})
	task := &model.Task{
		TaskID:     "task_public",
		Status:     model.TaskStatusSubmitted,
		Progress:   "0%",
		CreatedAt:  456,
		Properties: model.Properties{OriginModelName: "video-model"},
	}
	outcome := &taskSubmissionOutcome{Result: &relay.TaskSubmitResult{}, Task: task, RelayInfo: &relaycommon.RelayInfo{}}

	presentTaskSubmission(c, outcome)

	assert.JSONEq(t, `{"id":"task_public","object":"video","model":"video-model","status":"queued","progress":0,"created_at":456}`, recorder.Body.String())
	assert.NotContains(t, recorder.Body.String(), "task_id")
}

func TestExecuteTaskSubmissionRefundsWhenInsertFails(t *testing.T) {
	events := make([]string, 0, 3)
	database := setupTaskSubmissionDatabase(t, false, &events)
	_ = database
	billing := &taskSubmissionTestBilling{events: &events}
	c := taskSubmissionTestContext()
	info := taskSubmissionRelayInfo(billing)

	outcome, taskErr := executeTaskSubmissionWith(c, info, func(*gin.Context, *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
		return &relay.TaskSubmitResult{
			UpstreamTaskID: "upstream_private",
			Platform:       constant.TaskPlatform("plugin"),
		}, nil
	})

	assert.Nil(t, outcome)
	require.NotNil(t, taskErr)
	assert.Equal(t, "task_insert_failed", taskErr.Code)
	assert.Equal(t, []string{"reserve", "insert", "refund"}, events)
	assert.Equal(t, 1, billing.refunds)
	assert.False(t, c.Writer.Written())
}

func TestExecuteTaskSubmissionSettlementFailureStaysDurableAndWritesNothing(t *testing.T) {
	enableResponseBilling(t)
	events := make([]string, 0, 3)
	database := setupTaskSubmissionDatabase(t, true, &events)
	billing := &taskSubmissionTestBilling{events: &events, settleErr: errors.New("settlement failed")}
	c := taskSubmissionTestContext()
	c.Request.URL.Path = "/v1/tasks/render"
	c.Set(common.RequestIdKey, "failed-charge")
	info := taskSubmissionRelayInfo(billing)

	outcome, taskErr := executeTaskSubmissionWith(c, info, func(*gin.Context, *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
		return &relay.TaskSubmitResult{
			UpstreamTaskID: "upstream_private",
			Platform:       constant.TaskPlatform("plugin"),
		}, nil
	})

	assert.Nil(t, outcome)
	require.NotNil(t, taskErr)
	assert.Equal(t, "task_billing_settlement_failed", taskErr.Code)
	assert.Equal(t, []string{"reserve", "insert", "settle"}, events)
	assert.Zero(t, billing.refunds)
	var count int64
	require.NoError(t, database.Model(&model.Task{}).Where("task_id = ?", "task_public").Count(&count).Error)
	assert.Equal(t, int64(1), count)
	var task model.Task
	require.NoError(t, database.First(&task).Error)
	require.NotNil(t, task.PrivateData.BillingSettlement)
	assert.False(t, task.PrivateData.BillingSettlement.SubmissionConfirmed)
	assert.Nil(t, task.PrivateData.BillingSettlement.FinalQuota)
	assert.False(t, c.Writer.Written())
}

func TestExecuteTaskSubmissionPersistsPinnedPluginProvenance(t *testing.T) {
	events := make([]string, 0, 3)
	database := setupTaskSubmissionDatabase(t, true, &events)
	previousLogConsumeEnabled := common.LogConsumeEnabled
	common.LogConsumeEnabled = false
	t.Cleanup(func() { common.LogConsumeEnabled = previousLogConsumeEnabled })

	c := taskSubmissionTestContext()
	c.Set(common.RequestIdKey, "request-public")
	c.Set(pluginruntime.ContextKeyPinnedPlugin, pluginruntime.PinnedPlugin{
		Generation: &pluginruntime.RoutingGeneration{Number: 42},
		Plugin: &pluginruntime.LoadedPlugin{Meta: pluginruntime.Meta{
			Key:        "document-parser",
			Name:       "Document Parser",
			Version:    "1.2.3",
			APIVersion: 1,
			Author: pluginruntime.AuthorMeta{
				Name: "Community Author",
				URL:  "https://plugins.example/author",
			},
		}},
	})
	billing := &taskSubmissionTestBilling{events: &events}
	info := taskSubmissionRelayInfo(billing)

	outcome, taskErr := executeTaskSubmissionWith(c, info, func(*gin.Context, *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
		return &relay.TaskSubmitResult{
			UpstreamTaskID: "upstream-private",
			Platform:       constant.TaskPlatform("document-parser"),
		}, nil
	})

	require.Nil(t, taskErr)
	require.NotNil(t, outcome)
	require.NotNil(t, outcome.Task.PrivateData.Execution)
	require.NotNil(t, outcome.Task.PrivateData.Execution.TaskPlugin)
	assert.Equal(t, "request-public", outcome.Task.PrivateData.Execution.RequestID)
	assert.Equal(t, "/plugin/submit", outcome.Task.PrivateData.Execution.RequestPath)
	assert.Equal(t, "1.2.3", outcome.Task.PrivateData.Execution.TaskPlugin.Version)
	assert.Equal(t, uint64(42), outcome.Task.PrivateData.Execution.TaskPlugin.Generation)
	require.NotNil(t, outcome.Task.PrivateData.Execution.TaskPlugin.Author)
	assert.Equal(t, "Community Author", outcome.Task.PrivateData.Execution.TaskPlugin.Author.Name)
	assert.Equal(t, "https://plugins.example/author", outcome.Task.PrivateData.Execution.TaskPlugin.Author.URL)

	var stored model.Task
	require.NoError(t, database.Where("task_id = ?", "task_public").First(&stored).Error)
	require.NotNil(t, stored.PrivateData.Execution)
	require.NotNil(t, stored.PrivateData.Execution.TaskPlugin)
	assert.Equal(t, "document-parser", stored.PrivateData.Execution.TaskPlugin.Key)
	require.NotNil(t, stored.PrivateData.Execution.TaskPlugin.Author)
	assert.Equal(t, "Community Author", stored.PrivateData.Execution.TaskPlugin.Author.Name)
	assert.Equal(t, "upstream-private", stored.PrivateData.UpstreamTaskID)
}

// A submit route declaring retainResult: false persists the task row for
// billing but never writes the upstream snapshot for an immediate terminal
// result, while the in-memory task still carries it for the presenter. An
// asynchronous result on the same route is retained because polling and
// retrieval depend on it.
func TestExecuteTaskSubmissionHonorsRouteRetainResult(t *testing.T) {
	retainFalse := false
	for _, tc := range []struct {
		name          string
		immediate     *relaycommon.TaskInfo
		wantDiscarded bool
	}{
		{"immediate success is discarded", &relaycommon.TaskInfo{Status: model.TaskStatusSuccess, Progress: "100%"}, true},
		{"immediate failure is discarded", &relaycommon.TaskInfo{Status: model.TaskStatusFailure, Reason: "rejected"}, true},
		{"asynchronous result is retained", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := make([]string, 0, 3)
			database, _ := openTaskDialectDatabase(t, &model.Task{}, &model.User{}, &model.Channel{})
			previousDB := model.DB
			model.DB = database
			t.Cleanup(func() { model.DB = previousDB })
			previousLogConsumeEnabled := common.LogConsumeEnabled
			common.LogConsumeEnabled = false
			t.Cleanup(func() { common.LogConsumeEnabled = previousLogConsumeEnabled })

			c := taskSubmissionTestContext()
			c.Set(pluginruntime.ContextKeyPinnedRoute, pluginruntime.PinnedRoute{
				Plugin: &pluginruntime.LoadedPlugin{Meta: pluginruntime.Meta{Key: "sync-images"}},
				Route:  pluginruntime.Route{Method: http.MethodPost, Path: "/sync/images", Type: pluginruntime.RouteTypeSubmit, RetainResult: &retainFalse},
			})
			info := taskSubmissionRelayInfo(&taskSubmissionTestBilling{events: &events})
			upstream := []byte(`{"data":[{"url":"https://cdn.example/a.png"}]}`)

			outcome, taskErr := executeTaskSubmissionWith(c, info, func(*gin.Context, *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
				return &relay.TaskSubmitResult{
					UpstreamTaskID: "task_public",
					Platform:       constant.TaskPlatform("sync-images"),
					TaskData:       upstream,
					Immediate:      tc.immediate,
				}, nil
			})
			require.Nil(t, taskErr)
			require.NotNil(t, outcome)
			assert.JSONEq(t, string(upstream), string(outcome.Task.Data), "presenter keeps the in-memory snapshot")
			assert.Equal(t, tc.wantDiscarded, outcome.Task.PrivateData.ResultDiscarded)
			assert.Equal(t, !tc.wantDiscarded, outcome.Task.ResultRetrievable())

			var stored model.Task
			require.NoError(t, database.Where("task_id = ?", "task_public").First(&stored).Error)
			assert.Equal(t, tc.wantDiscarded, stored.PrivateData.ResultDiscarded)
			var nullCount int64
			require.NoError(t, database.Model(&model.Task{}).Where("task_id = ? AND data IS NULL", "task_public").Count(&nullCount).Error)
			if tc.wantDiscarded {
				assert.Equal(t, int64(1), nullCount, "snapshot column must stay NULL")
				artifacts, err := projectTaskArtifacts(&stored)
				require.NoError(t, err)
				assert.Empty(t, artifacts)
			} else {
				assert.Equal(t, int64(0), nullCount)
				assert.JSONEq(t, string(upstream), string(stored.Data))
			}
			listed := model.TaskGetAllUserTask(1, 0, 10, model.SyncTaskQueryParams{})
			require.Len(t, listed, 1)
			assert.Empty(t, listed[0].Data, "task lists never select the snapshot column")
		})
	}
}

func TestExecuteTaskSubmissionRefundsCancellationBeforeDurableBarrier(t *testing.T) {
	events := make([]string, 0, 2)
	setupTaskSubmissionDatabase(t, true, &events)
	billing := &taskSubmissionTestBilling{events: &events}
	c := taskSubmissionTestContext()
	requestContext, cancel := context.WithCancel(c.Request.Context())
	c.Request = c.Request.WithContext(requestContext)
	info := taskSubmissionRelayInfo(billing)

	outcome, taskErr := executeTaskSubmissionWith(c, info, func(*gin.Context, *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
		cancel()
		return &relay.TaskSubmitResult{
			UpstreamTaskID: "upstream_private",
			Platform:       constant.TaskPlatform("plugin"),
		}, nil
	})

	assert.Nil(t, outcome)
	require.NotNil(t, taskErr)
	assert.Equal(t, "request_cancelled", taskErr.Code)
	assert.Equal(t, []string{"refund"}, events)
	assert.Equal(t, 1, billing.refunds)
	assert.False(t, c.Writer.Written())
}

func TestExecuteTaskSubmissionDisconnectBeforeUpstreamAcceptanceSkipsSubmitAndRefunds(t *testing.T) {
	events := make([]string, 0, 1)
	setupTaskSubmissionDatabase(t, true, &events)
	billing := &taskSubmissionTestBilling{events: &events}
	c := taskSubmissionTestContext()
	requestContext, cancel := context.WithCancel(c.Request.Context())
	cancel()
	c.Request = c.Request.WithContext(requestContext)
	info := taskSubmissionRelayInfo(billing)
	submitted := false

	outcome, taskErr := executeTaskSubmissionWith(c, info, func(*gin.Context, *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
		submitted = true
		return nil, nil
	})

	assert.Nil(t, outcome)
	require.NotNil(t, taskErr)
	assert.Equal(t, "request_cancelled", taskErr.Code)
	assert.False(t, submitted)
	assert.Equal(t, []string{"refund"}, events)
	assert.Equal(t, 1, billing.refunds)
	assert.False(t, c.Writer.Written())
}

func TestExecuteTaskSubmissionCallerCancellationDuringSubmitRefundsBeforeDurableBarrier(t *testing.T) {
	events := make([]string, 0, 1)
	setupTaskSubmissionDatabase(t, true, &events)
	billing := &taskSubmissionTestBilling{events: &events}
	c := taskSubmissionTestContext()
	requestContext, cancel := context.WithCancel(c.Request.Context())
	c.Request = c.Request.WithContext(requestContext)
	info := taskSubmissionRelayInfo(billing)
	submitStarted := make(chan struct{})
	done := make(chan struct{})
	var outcome *taskSubmissionOutcome
	var taskErr *dto.TaskError

	go func() {
		defer close(done)
		outcome, taskErr = executeTaskSubmissionWith(c, info, func(c *gin.Context, _ *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
			close(submitStarted)
			<-c.Request.Context().Done()
			return nil, service.TaskErrorWrapperLocal(c.Request.Context().Err(), "do_request_failed", http.StatusInternalServerError)
		})
	}()
	select {
	case <-submitStarted:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "submission did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "submission did not stop after disconnect")
	}

	assert.Nil(t, outcome)
	require.NotNil(t, taskErr)
	assert.Equal(t, "request_cancelled", taskErr.Code)
	assert.Equal(t, []string{"refund"}, events)
	assert.Equal(t, 1, billing.refunds)
	assert.False(t, c.Writer.Written())
}

func TestExecuteTaskSubmissionDisconnectAfterDurableInsertDoesNotRefund(t *testing.T) {
	events := make([]string, 0, 3)
	database := setupTaskSubmissionDatabase(t, true, &events)
	previousLogConsumeEnabled := common.LogConsumeEnabled
	common.LogConsumeEnabled = false
	t.Cleanup(func() { common.LogConsumeEnabled = previousLogConsumeEnabled })
	c := taskSubmissionTestContext()
	requestContext, cancel := context.WithCancel(c.Request.Context())
	c.Request = c.Request.WithContext(requestContext)
	billing := &taskSubmissionTestBilling{
		events:   &events,
		onSettle: cancel,
	}
	info := taskSubmissionRelayInfo(billing)

	outcome, taskErr := executeTaskSubmissionWith(c, info, func(*gin.Context, *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
		return &relay.TaskSubmitResult{
			UpstreamTaskID: "upstream_private",
			Platform:       constant.TaskPlatform("plugin"),
		}, nil
	})

	require.Nil(t, taskErr)
	require.NotNil(t, outcome)
	assert.Equal(t, "task_public", outcome.Task.TaskID)
	assert.Equal(t, []string{"reserve", "insert", "settle"}, events)
	assert.Zero(t, billing.refunds)
	var count int64
	require.NoError(t, database.Model(&model.Task{}).Where("task_id = ?", "task_public").Count(&count).Error)
	assert.Equal(t, int64(1), count)
	assert.False(t, c.Writer.Written())
}

// setupTaskSubmissionDatabase opens the dialect selected by
// TEST_TASK_DB_DIALECT (SQLite in memory by default) and records every task
// INSERT in events so tests can assert the reserve → insert → settle order.
// Without migrate the task table does not exist and inserts fail.
func setupTaskSubmissionDatabase(t *testing.T, migrate bool, events *[]string) *gorm.DB {
	t.Helper()
	previousDB := model.DB
	var models []any
	if migrate {
		models = append(models, &model.Task{})
	}
	database, _ := openTaskDialectDatabase(t, models...)
	require.NoError(t, database.Callback().Create().Before("gorm:create").Register("test:task-submit-order", func(*gorm.DB) {
		*events = append(*events, "insert")
	}))
	model.DB = database
	t.Cleanup(func() { model.DB = previousDB })
	return database
}

func taskSubmissionTestContext() *gin.Context {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/plugin/submit", strings.NewReader(`{}`))
	return c
}

func taskSubmissionRelayInfo(billing relaycommon.BillingSettler) *relaycommon.RelayInfo {
	return &relaycommon.RelayInfo{
		UserId:          1,
		UsingGroup:      "default",
		OriginModelName: "plugin-model",
		Billing:         billing,
		TaskRelayInfo: &relaycommon.TaskRelayInfo{
			PublicTaskID:  "task_public",
			LockedChannel: &model.Channel{Id: 1, Type: constant.ChannelTypeTaskPlugin, Name: "plugin"},
		},
		ChannelMeta: &relaycommon.ChannelMeta{ChannelId: 1, ChannelType: constant.ChannelTypeTaskPlugin},
	}
}

// Uses the real submit adaptor, expression evaluator, BillingSession, task row
// and consume log. Set TEST_TASK_DB_DIALECT plus TEST_MYSQL_DSN or
// TEST_POSTGRES_DSN to exercise the same contract on an external test database.
// Unique table prefixes keep the fixture isolated from all existing tables.
// openTaskDialectDatabase opens the engine selected by TEST_TASK_DB_DIALECT
// (default SQLite in memory; MySQL and PostgreSQL through TEST_MYSQL_DSN and
// TEST_POSTGRES_DSN) with a unique table prefix, migrates the given models and
// drops them on cleanup. It logs the engine version so database verification
// runs leave a record.
func openTaskDialectDatabase(t *testing.T, models ...any) (*gorm.DB, common.DatabaseType) {
	t.Helper()
	dialect := common.DatabaseType(os.Getenv("TEST_TASK_DB_DIALECT"))
	prefix := fmt.Sprintf("tsubmit_%d_", time.Now().UnixNano())
	var driver gorm.Dialector
	switch dialect {
	case "", common.DatabaseTypeSQLite:
		dialect = common.DatabaseTypeSQLite
		// Both confirmation writers and the nested subscription refund
		// transaction need independent connections to the same test database.
		driver = sqlite.Open("file:" + prefix + "?mode=memory&cache=shared")
	case common.DatabaseTypeMySQL:
		require.NotEmpty(t, os.Getenv("TEST_MYSQL_DSN"))
		driver = mysql.Open(os.Getenv("TEST_MYSQL_DSN"))
	case common.DatabaseTypePostgreSQL:
		require.NotEmpty(t, os.Getenv("TEST_POSTGRES_DSN"))
		driver = postgres.New(postgres.Config{DSN: os.Getenv("TEST_POSTGRES_DSN"), PreferSimpleProtocol: true})
	default:
		t.Fatalf("unsupported test dialect %q", dialect)
	}
	db, err := gorm.Open(driver, &gorm.Config{NamingStrategy: schema.NamingStrategy{TablePrefix: prefix}})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(4)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(models...))
	t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(models...)) })
	var version string
	if dialect == common.DatabaseTypeSQLite {
		require.NoError(t, db.Raw("SELECT sqlite_version()").Scan(&version).Error)
	} else {
		require.NoError(t, db.Raw("SELECT version()").Scan(&version).Error)
	}
	t.Logf("database: %s %s", dialect, version)
	return db, dialect
}

func setupTaskBillingDatabase(t *testing.T) *gorm.DB {
	t.Helper()
	db, dialect := openTaskDialectDatabase(
		t,
		&model.User{},
		&model.Channel{},
		&model.Task{},
		&model.Midjourney{},
		&model.Log{},
		&model.Token{},
		&model.SubscriptionPlan{},
		&model.UserSubscription{},
		&model.SubscriptionPreConsumeRecord{},
	)
	oldDB, oldLogDB := model.DB, model.LOG_DB
	oldMain, oldLog := common.MainDatabaseType(), common.LogDatabaseType()
	// Keep asynchronous performance samples from reading the Redis flag
	// while this fixture restores it during cleanup.
	metrics := config.GlobalConfig.Get("perf_metrics_setting").(*perf_metrics_setting.PerfMetricsSetting)
	oldMetrics := metrics.Enabled
	metrics.Enabled = false
	oldReminders := common.QuotaRemindEnabled
	common.QuotaRemindEnabled = false
	oldRedis, oldMemory, oldBatch, oldConsume, oldExport := common.RedisEnabled, common.MemoryCacheEnabled, common.BatchUpdateEnabled, common.LogConsumeEnabled, common.DataExportEnabled
	model.DB, model.LOG_DB = db, db
	common.SetDatabaseTypes(dialect, dialect)
	common.RedisEnabled, common.MemoryCacheEnabled, common.BatchUpdateEnabled, common.LogConsumeEnabled, common.DataExportEnabled = false, false, false, true, false
	t.Cleanup(func() {
		model.DB, model.LOG_DB = oldDB, oldLogDB
		common.QuotaRemindEnabled = oldReminders
		common.SetDatabaseTypes(oldMain, oldLog)
		common.RedisEnabled, common.MemoryCacheEnabled, common.BatchUpdateEnabled, common.LogConsumeEnabled, common.DataExportEnabled = oldRedis, oldMemory, oldBatch, oldConsume, oldExport
		metrics.Enabled = oldMetrics
		_ = model.PurgeSubscriptionPlanCache()
	})

	return db
}

func enableResponseBilling(t *testing.T) *operation_setting.ResponseBillingSetting {
	t.Helper()
	settings := config.GlobalConfig.Get("response_billing").(*operation_setting.ResponseBillingSetting)
	previous := *settings
	t.Cleanup(func() { *settings = previous })
	settings.Enabled, settings.IncludeUsage = true, true
	return settings
}

func TestImmediateTaskSettlementDatabase(t *testing.T) {
	db := setupTaskBillingDatabase(t)
	enableResponseBilling(t)
	const expression = `u("units") == 7 ? tier("missing", u("missing") * 1.0) : u("units") == 8 ? tier("invalid", -1.0) : u("units") > 3 ? tier("bulk", u("units") * 0.01) : tier("small", u("units") * 0.01)`
	withTieredBillingConfig(t, map[string]string{"document-model": "tiered_expr"}, map[string]string{"document-model": expression})
	const source = `
export const meta={apiVersion:1,key:"generic-settlement",name:"Generic settlement",version:"1.0.0",author:{name:"Test"},models:["document-model"],fetchMode:"per_task",usageSchema:{units:{type:"number",unit:"count"}}};
export function buildSubmitRequest(ctx){return {url:ctx.baseUrl+"/compile",body:ctx.requestBody};}
export function parseSubmitResponse(ctx,resp){return {taskId:"vendor-job",taskData:resp.body,immediate:{status:resp.body.status,reason:"provider rejected job"}};}
export function extractUsage(){return {units:4};}
export function extractUsageOnComplete(ctx,result,body){return body.usage;}
export function parseTaskResult(){throw new Error("completed submissions must not poll");}
export function buildQueryRequest(){throw new Error("completed submissions must not poll");}
`
	plugin, err := pluginruntime.CompilePlugin(source, pluginruntime.Options{})
	require.NoError(t, err)
	for index, tc := range []struct {
		name, status string
		actual       any
		count        float64
	}{
		{"partial", "SUCCESS", 2, 2}, {"zero", "SUCCESS", 0, 0}, {"larger", "SUCCESS", 6, 6},
		{"invalid usage", "SUCCESS", -1, 4}, {"expression failure", "SUCCESS", 7, 4}, {"negative result", "SUCCESS", 8, 4}, {"missing usage", "SUCCESS", nil, 4}, {"failed", "FAILURE", 9, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				body := map[string]any{"status": tc.status}
				if tc.actual != nil {
					body["usage"] = map[string]any{"units": tc.actual}
				}
				encoded, err := common.Marshal(body)
				if err != nil {
					panic(err)
				}
				_, _ = w.Write(encoded)
			}))
			defer server.Close()
			initial := int(20 * common.QuotaPerUnit)
			user := model.User{Username: fmt.Sprintf("task_user_%d", index), AffCode: fmt.Sprintf("task_aff_%d", index), Quota: initial}
			require.NoError(t, db.Create(&user).Error)
			ch := model.Channel{Name: "test provider", Type: constant.ChannelTypeTaskPlugin}
			require.NoError(t, db.Create(&ch).Error)
			c := taskSubmissionTestContext()
			c.Request.URL.Path = "/v1/tasks/generic-settlement"
			c.Set(common.RequestIdKey, "submit-immediate")
			c.Set("group", "default")
			c.Set("username", user.Username)
			c.Set("task_request", map[string]any{"model": "document-model"})
			c.Set(pluginruntime.ContextKeyPinnedPlugin, pluginruntime.PinnedPlugin{Plugin: plugin})
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "document-model")
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, server.URL)
			common.SetContextKey(c, constant.ContextKeyChannelId, ch.Id)
			common.SetContextKey(c, constant.ContextKeyChannelType, ch.Type)
			info := taskSubmissionRelayInfo(nil)
			info.UserId = user.Id
			info.OriginModelName = "document-model"
			info.UserGroup = "default"
			info.UsingGroup = "default"
			info.IsPlayground = true
			info.UserSetting.BillingPreference = "wallet_only"
			info.PublicTaskID = model.GenerateTaskID()
			info.LockedChannel = &ch
			outcome, taskErr := executeTaskSubmission(c, info)
			require.Nil(t, taskErr)
			require.NotNil(t, outcome)
			want := common.QuotaRound(tc.count * 0.01 * common.QuotaPerUnit)
			assert.Equal(t, want, outcome.Result.Quota)
			assert.Equal(t, want, info.PriceData.Quota)
			var stored model.Task
			require.NoError(t, db.Where("task_id = ?", info.PublicTaskID).First(&stored).Error)
			assert.Equal(t, want, stored.Quota)
			assert.Equal(t, model.TaskStatus(tc.status), stored.Status)
			saved := stored.PrivateData.BillingSettlement
			require.NotNil(t, saved)
			assert.True(t, saved.SubmissionConfirmed)
			require.NotNil(t, outcome.Billing)
			assert.Equal(t, "submit-immediate", outcome.Billing.RequestID)
			assert.Equal(t, info.PublicTaskID, outcome.Billing.TaskID)
			switch tc.name {
			case "invalid usage", "expression failure", "negative result":
				assert.Nil(t, saved.FinalQuota)
				assert.Equal(t, "pending", outcome.Billing.Settlement)
				assert.Nil(t, outcome.Billing.AmountCNY)
			default:
				require.NotNil(t, saved.FinalQuota)
				assert.Equal(t, want, *saved.FinalQuota)
				assert.Equal(t, stored.Status, saved.FinalStatus)
				assert.Equal(t, "settled", outcome.Billing.Settlement)
				require.NotNil(t, outcome.Billing.AmountCNY)
				assert.Equal(t, fmt.Sprintf("%.6f", tc.count*0.073), *outcome.Billing.AmountCNY)
			}
			assert.Positive(t, stored.FinishTime)
			assert.Equal(t, float64(4), info.TieredBillingSnapshot.EstimatedQuotaBeforeGroup/(0.01*common.QuotaPerUnit))
			if tc.status == "SUCCESS" {
				assert.Equal(t, tc.count, stored.PrivateData.BillingContext.TieredSnapshot.UsageFacts["units"])
			}
			var updated model.User
			require.NoError(t, db.First(&updated, user.Id).Error)
			assert.Equal(t, initial-want, updated.Quota)
			assert.Equal(t, want, updated.UsedQuota)
			var logs []model.Log
			require.NoError(t, db.Where("user_id = ?", user.Id).Find(&logs).Error)
			require.Len(t, logs, 1)
			assert.Equal(t, want, logs[0].Quota)
			var other map[string]any
			require.NoError(t, common.UnmarshalJsonStr(logs[0].Other, &other))
			if tc.status == "SUCCESS" {
				assert.Equal(t, tc.count, other["usage_facts"].(map[string]any)["units"])
			}
			assert.False(t, c.Writer.Written(), "presentation must follow persistence and settlement")
			require.NoError(t, info.Billing.Settle(want))
			info.Billing.Refund(c)
			require.NoError(t, db.First(&updated, user.Id).Error)
			assert.Equal(t, initial-want, updated.Quota, "terminal settlement is idempotent")
		})
	}
}

// Exercise real route preparation, channel re-pinning and wallet/token/
// subscription accounting. Only selection of the second channel is
// deterministic here.
func TestStructuredTaskRetryDatabase(t *testing.T) {
	db := setupTaskBillingDatabase(t)
	previousRetries, previousDisable, previousLog := common.RetryTimes, common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled
	common.RetryTimes, common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled = 1, false, false
	t.Cleanup(func() {
		common.RetryTimes, common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled = previousRetries, previousDisable, previousLog
	})
	service.InitHttpClient()
	withTieredBillingConfig(t, map[string]string{"document-model": "tiered_expr"}, map[string]string{"document-model": `tier("fixed",0.01)`})
	const source = `
export const meta={apiVersion:1,key:"KEY",name:"Retry test",version:"1.0.0",author:{name:"Test"},models:["document-model"],fetchMode:"per_task",
routes:[{method:"POST",path:"/plugin/submit",type:"submit",decode:"create",render:"show"OPT}]};
export const native={
  create(ctx){return {kind:"submit",model:ctx.body.value.model,requestBody:ctx.body.value};},
  show(ctx,task){return {id:task.task_id};},
  error(ctx,e){return {by:meta.key,upstream:e.upstream || null,message:e.message};}
};
export function buildSubmitRequest(ctx){return {url:ctx.baseUrl+"/"+meta.key,body:ctx.requestBody};}
export function parseSubmitResponse(ctx,resp){return {taskId:resp.body.id,taskData:resp.body};}
export function buildQueryRequest(){return {};}
export function parseTaskResult(){return {status:"SUCCESS"};}
`
	registry := pluginruntime.NewRegistry()
	for _, spec := range []struct {
		key string
		opt string
	}{
		{"retry-alpha", `,upstreamError:"structured"`},
		{"retry-beta", `,upstreamError:"structured"`},
		{"retry-plain", ""},
	} {
		code := strings.Replace(strings.Replace(source, "KEY", spec.key, 1), "OPT", spec.opt, 1)
		_, err := registry.Register(code, pluginruntime.Options{})
		require.NoError(t, err)
	}
	gen := registry.Generation()
	candidates := gen.LookupDeclaredRoutes("POST", "/plugin/submit")
	require.Len(t, candidates, 3)
	for i, tc := range []struct {
		name        string
		secondIdx   int
		status      int
		billingPref string
		want        string
	}{
		{"final HTTP failure", 1, 400, "wallet_only", `{"by":"retry-beta","upstream":{"status":400,"code":2101,"retryAfter":"2"},"message":"Invalid request"}`},
		{"retry switches to non-structured plugin", 2, 400, "wallet_only", `{"by":"retry-plain","upstream":null,"message":"{\"error\":{\"code\":2101,\"message\":\"last-private\"}}"}`},
		{"local failure", 1, 0, "wallet_only", `{"by":"retry-beta","upstream":null,"message":"Task request failed"}`},
		{"retry succeeds", 1, 200, "wallet_only", ""},
		{"subscription final failure refunds", 1, 503, "subscription_only", `{"by":"retry-beta","upstream":{"status":503,"retryAfter":"2"},"message":"Task request failed"}`},
		{"subscription retry succeeds and settles idempotently", 1, 200, "subscription_only", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initial := int(20 * common.QuotaPerUnit)
			charge := common.QuotaRound(0.01 * common.QuotaPerUnit)
			user := model.User{Username: fmt.Sprintf("retry_user_%d", i), AffCode: fmt.Sprintf("retry_%d", i), Quota: initial}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: fmt.Sprintf("retry-token-%d", i), RemainQuota: initial}
			require.NoError(t, db.Create(&token).Error)
			var sub *model.UserSubscription
			if tc.billingPref == "subscription_only" {
				plan := model.SubscriptionPlan{
					Title:               fmt.Sprintf("RetryPlan-%d", i),
					DurationUnit:        model.SubscriptionDurationDay,
					DurationValue:       1,
					TotalAmount:         int64(initial),
					QuotaResetPeriod:    model.SubscriptionResetNever,
					AllowWalletOverflow: common.GetPointer(false),
					Enabled:             true,
				}
				require.NoError(t, db.Create(&plan).Error)
				now := model.GetDBTimestamp()
				created := model.UserSubscription{
					UserId:              user.Id,
					PlanId:              plan.Id,
					AmountTotal:         int64(initial),
					AmountUsed:          0,
					StartTime:           now,
					EndTime:             now + 3600,
					Status:              "active",
					AllowWalletOverflow: false,
				}
				require.NoError(t, db.Create(&created).Error)
				sub = &created
			}
			secondKey := candidates[tc.secondIdx].Plugin.Meta.Key
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if sub != nil {
					var heldSub model.UserSubscription
					assert.NoError(t, db.First(&heldSub, sub.Id).Error)
					assert.Equal(t, int64(charge), heldSub.AmountUsed)
				} else {
					var held model.User
					assert.NoError(t, db.First(&held, user.Id).Error)
					assert.Equal(t, initial-charge, held.Quota)
				}
				w.Header().Set("Content-Type", "application/json")
				if calls.Add(1) == 1 {
					assert.Equal(t, "/retry-alpha", r.URL.Path)
					w.Header().Set("Retry-After", "9")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"code":123,"message":"first-private"}`))
					return
				}
				assert.Equal(t, "/"+secondKey, r.URL.Path)
				w.Header().Set("Retry-After", "2")
				w.WriteHeader(tc.status)
				if tc.status == 200 {
					_, _ = w.Write([]byte(`{"id":"vendor-job"}`))
					return
				}
				_, _ = w.Write([]byte(`{"error":{"code":2101,"message":"last-private"}}`))
			}))
			defer server.Close()
			channels := make([]model.Channel, len(candidates))
			for j, candidate := range candidates {
				channels[j] = model.Channel{Name: candidate.Plugin.Meta.Key, Type: constant.ChannelTypeTaskPlugin, Key: "test", BaseURL: &server.URL}
				channels[j].SetSetting(kitdto.ChannelSettings{TaskPluginKey: candidate.Plugin.Meta.Key})
				require.NoError(t, db.Create(&channels[j]).Error)
			}
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest("POST", "/plugin/submit", strings.NewReader(`{"model":"document-model"}`))
			c.Request.Header.Set("Content-Type", "application/json")
			c.Set("group", "default")
			c.Set("username", user.Username)
			c.Set("id", user.Id)
			c.Set(pluginruntime.ContextKeyPinnedRoute, pluginruntime.PinnedRoute{Generation: gen, Plugin: candidates[0].Plugin, Route: candidates[0].Route, Candidates: candidates})
			middleware.PrepareTaskPluginRoute()(c)
			require.False(t, c.IsAborted(), rec.Body.String())
			require.Nil(t, middleware.SetupContextForSelectedChannel(c, &channels[0], "document-model"))
			info := taskSubmissionRelayInfo(nil)
			info.RequestId = fmt.Sprintf("retry-req-%d", i)
			info.UserId, info.TokenId, info.TokenKey = user.Id, token.Id, token.Key
			info.UserGroup, info.OriginModelName = "default", "document-model"
			info.UserSetting.BillingPreference = tc.billingPref
			info.PublicTaskID, info.LockedChannel = model.GenerateTaskID(), &channels[0]
			outcome, taskErr := executeTaskSubmissionWith(c, info, func(ctx *gin.Context, ri *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
				if ri.RetryIndex == 1 && tc.status == 0 {
					return nil, service.TaskErrorWrapperLocal(errors.New("local failure"), "local", 500)
				}
				result, err := relay.RelayTaskSubmit(ctx, ri)
				if err != nil && tc.secondIdx != 2 {
					assert.NotContains(t, fmt.Sprint(err.Error, err.Message), "private")
				}
				ri.LockedChannel = &channels[tc.secondIdx]
				return result, err
			})
			require.False(t, c.Writer.Written())
			expectedCalls := int32(2)
			if tc.status == 0 {
				expectedCalls = 1
			}
			require.Equal(t, expectedCalls, calls.Load(), "%+v", taskErr)
			var tasks int64
			require.NoError(t, db.Model(&model.Task{}).Where("user_id = ?", user.Id).Count(&tasks).Error)
			if tc.status == 200 {
				require.Nil(t, taskErr)
				require.NotNil(t, outcome)
				assert.Equal(t, int64(1), tasks)
				require.NoError(t, info.Billing.Settle(charge))
				info.Billing.Refund(c)
			} else {
				require.NotNil(t, taskErr)
				assert.Nil(t, outcome)
				assert.Zero(t, tasks)
				respondTaskSubmissionError(c, taskErr)
				assert.Equal(t, taskErr.StatusCode, rec.Code)
				assert.JSONEq(t, tc.want, rec.Body.String())
				charge = 0
			}
			require.Eventually(t, func() bool {
				var u model.User
				var tok model.Token
				if db.First(&u, user.Id).Error != nil || db.First(&tok, token.Id).Error != nil {
					return false
				}
				if sub != nil {
					var s model.UserSubscription
					if db.First(&s, sub.Id).Error != nil {
						return false
					}
					if tc.status != 200 {
						var recRow model.SubscriptionPreConsumeRecord
						if db.Where("request_id = ?", info.RequestId).First(&recRow).Error != nil || recRow.Status != "refunded" {
							return false
						}
					}
					return s.AmountUsed == int64(charge) && u.Quota == initial && u.UsedQuota == charge && tok.RemainQuota == initial-charge && tok.UsedQuota == charge
				}
				return u.Quota == initial-charge && u.UsedQuota == charge && tok.RemainQuota == initial-charge && tok.UsedQuota == charge
			}, 3*time.Second, 10*time.Millisecond)
		})
	}
}

func TestStructuredSubmitPreservesRetryPolicy(t *testing.T) {
	c := taskSubmissionTestContext()
	c.Set(pluginruntime.ContextKeyPinnedRoute, pluginruntime.PinnedRoute{
		Route: pluginruntime.Route{Type: pluginruntime.RouteTypeSubmit, UpstreamError: pluginruntime.RouteUpstreamErrorStructured},
	})
	for _, tc := range []struct {
		status int
		want   string
	}{
		{400, "stop"}, {408, "stop"}, {504, "stop"}, {524, "stop"},
		{401, "retry"}, {403, "retry"}, {429, "retry"}, {503, "retry"},
	} {
		taskErr := &dto.TaskError{StatusCode: tc.status, Upstream: &dto.TaskUpstreamError{Status: tc.status}}
		assert.Equal(t, tc.want, decideTaskRetry(c, taskErr, 1).Action, tc.status)
		assert.Equal(t, "stop", decideTaskRetry(c, taskErr, 0).Action, tc.status)
	}
}

func TestAcceptedSubmitStreamNeverRetries(t *testing.T) {
	c := taskSubmissionTestContext()
	assert.Equal(t, service.PolicyDecision{Action: "stop", Reason: "task_accepted", Source: "system"}, decideTaskRetry(c, &dto.TaskError{StatusCode: 502, LocalError: true, NoRetry: true}, 3))
}

// Local task rejections carry a message but no cause; the response and the
// decision record must still be produced.
func TestRespondTaskSubmissionErrorWithoutCause(t *testing.T) {
	previousErrorLog := constant.ErrorLogEnabled
	constant.ErrorLogEnabled = false
	t.Cleanup(func() { constant.ErrorLogEnabled = previousErrorLog })
	c := taskSubmissionTestContext()
	taskErr := &dto.TaskError{Code: "get_channel_failed", Message: "no channel", StatusCode: http.StatusServiceUnavailable, LocalError: true}
	require.NotPanics(t, func() { respondTaskSubmissionError(c, taskErr) })
	assert.Equal(t, http.StatusServiceUnavailable, c.Writer.Status())
	events := service.RequestPolicy(c).Events()
	require.Len(t, events, 1)
	assert.Equal(t, service.PolicyDecision{Action: "stop", Reason: "request_failed", Source: "system"}, events[0].Decision)
	assert.Equal(t, http.StatusServiceUnavailable, events[0].Status)
	assert.Equal(t, service.PolicyDecision{Action: "stop", Reason: "local_rejection", Source: "system"}, decideTaskRetry(c, &dto.TaskError{StatusCode: http.StatusForbidden, LocalError: true, Message: "billing"}, 2), "local errors stop once the status rules do not force a retry")
}

func TestExecuteTaskSubmissionRefundsWhenFinalReserveFails(t *testing.T) {
	events := []string{}
	setupTaskSubmissionDatabase(t, true, &events)
	billing := &taskSubmissionTestBilling{events: &events, reserveErr: errors.New("insufficient funds")}
	c := taskSubmissionTestContext()
	info := taskSubmissionRelayInfo(billing)
	outcome, taskErr := executeTaskSubmissionWith(c, info, func(*gin.Context, *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
		return &relay.TaskSubmitResult{Platform: "plugin", Quota: 600, Immediate: &relaycommon.TaskInfo{Status: "SUCCESS"}}, nil
	})
	require.Nil(t, outcome)
	require.NotNil(t, taskErr)
	assert.Equal(t, http.StatusForbidden, taskErr.StatusCode)
	assert.Equal(t, []string{"reserve", "refund"}, events)
	assert.Equal(t, 1, billing.refunds)
	assert.False(t, c.Writer.Written())
}

func TestTaskBillingConfirmationDatabase(t *testing.T) {
	db := setupTaskBillingDatabase(t)
	settings := enableResponseBilling(t)
	display := operation_setting.GetResponseBilling()
	// A row written before tracking was enabled is never inferred settled,
	// even when status and quota happen to look like a complete refund.
	legacy := model.Task{UserId: 1, TaskID: "legacy", Status: model.TaskStatusFailure, PrivateData: model.TaskPrivateData{TokenId: 3, Execution: &model.TaskExecutionSnapshot{RequestID: "old"}}}
	require.NoError(t, db.Create(&legacy).Error)
	get := func(t *testing.T, user, token int, id string) string {
		t.Helper()
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/tasks/"+id, nil)
		c.Set("id", user)
		c.Set("token_id", token)
		c.Set(common.RequestIdKey, "get-request")
		c.Header(common.RequestIdKey, "get-request")
		c.Params = gin.Params{{Key: "key", Value: id}}
		GetTask(c)
		assert.Equal(t, "get-request", recorder.Header().Get(common.RequestIdKey))
		if user == 1 {
			require.Equal(t, 200, recorder.Code)
			assert.Equal(t, id, ojson.Get(recorder.Body.String(), "task_id").Str)
		} else {
			assert.NotEqual(t, 200, recorder.Code)
		}
		if ojson.Get(recorder.Body.String(), "newapi_billing").Exists() {
			assert.Equal(t, "private, no-store", recorder.Header().Get("Cache-Control"))
		}
		return recorder.Body.String()
	}
	assert.NotContains(t, get(t, 1, 3, "legacy"), "newapi_billing")
	for _, tc := range []struct {
		name, requestID string
		version         int
		finalStatus     model.TaskStatus
		finalQuota      int
		pending         bool
	}{
		{"missing request id", "", 1, model.TaskStatusSuccess, 0, false},
		{"unknown version", "submit", 2, model.TaskStatusSuccess, 0, false},
		{"different status", "submit", 1, model.TaskStatusFailure, 0, true},
		{"different quota", "submit", 1, model.TaskStatusSuccess, 50, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saved := service.NewTaskBillingSettlement(display, nil)
			saved.Version, saved.SubmissionConfirmed, saved.FinalStatus, saved.FinalQuota = tc.version, true, tc.finalStatus, &tc.finalQuota
			task := model.Task{UserId: 1, TaskID: model.GenerateTaskID(), Status: model.TaskStatusSuccess, PrivateData: model.TaskPrivateData{TokenId: 3, Execution: &model.TaskExecutionSnapshot{RequestID: tc.requestID}, BillingSettlement: saved}}
			require.NoError(t, db.Create(&task).Error)
			billing := ojson.Get(get(t, 1, 3, task.TaskID), "newapi_billing")
			if tc.pending {
				assert.Equal(t, "pending", billing.Get("settlement").Str)
				assert.Equal(t, "null", billing.Get("amount_cny").Raw)
			} else {
				assert.False(t, billing.Exists())
			}
		})
	}
	for _, order := range []string{"submit first", "finish first", "concurrent"} {
		t.Run(order, func(t *testing.T) {
			settings.Enabled = true
			requestID := "opaque-submit"
			task := model.Task{UserId: 1, TaskID: model.GenerateTaskID(), Quota: 100, Status: model.TaskStatusSubmitted,
				PrivateData: model.TaskPrivateData{TokenId: 3, Execution: &model.TaskExecutionSnapshot{RequestID: requestID}, BillingSettlement: service.NewTaskBillingSettlement(display, nil), UpstreamTaskID: "hidden-upstream"}}
			require.NoError(t, db.Create(&task).Error)
			assert.JSONEq(t, `{"settlement":"pending","request_id":"opaque-submit","task_id":"`+task.TaskID+`","amount_cny":null}`, ojson.Get(get(t, 1, 3, task.TaskID), "newapi_billing").Raw)
			var poller, loser model.Task
			require.NoError(t, db.First(&poller, task.ID).Error)
			require.NoError(t, db.First(&loser, task.ID).Error)
			original := poller.Snapshot()
			// A newer progress update and the submit confirmation can both
			// land between the poller's read and its CAS.
			var progress model.Task
			require.NoError(t, db.First(&progress, task.ID).Error)
			progress.Progress = "40%"
			progress.PrivateData.PluginState = []byte(`{"saved":true}`)
			// Status-only callers still own their polling fields, but cannot
			// erase a newer confirmation written by the submitter.
			submit := model.TaskBillingConfirmation{Submission: true}
			if order == "submit first" {
				require.NoError(t, task.ConfirmBilling(submit))
			}
			won, err := progress.UpdateWithStatus(original.Status)
			require.NoError(t, err)
			require.True(t, won)
			assert.Equal(t, order == "submit first", progress.PrivateData.BillingSettlement.SubmissionConfirmed)
			settings.Enabled = false
			poller.Status = model.TaskStatusSuccess
			poller.PrivateData.ResultURL = "https://example.test/result"
			won, err = poller.UpdateFromSnapshot(original)
			require.NoError(t, err)
			require.True(t, won)
			loser.Status = model.TaskStatusFailure
			won, err = loser.UpdateFromSnapshot(original)
			require.NoError(t, err)
			assert.False(t, won)
			assert.NotContains(t, get(t, 1, 3, task.TaskID), "newapi_billing")
			settings.Enabled = true
			assert.Equal(t, "pending", ojson.Get(get(t, 1, 3, task.TaskID), "newapi_billing.settlement").Str)
			poller.Quota = 80
			final := model.TaskBillingConfirmation{Final: true, PreviousQuota: 100, ImageCount: common.GetPointer(2)}
			if order == "concurrent" {
				start := make(chan struct{})
				results := make(chan error, 2)
				go func() { <-start; results <- task.ConfirmBilling(submit) }()
				go func() { <-start; results <- poller.ConfirmBilling(final) }()
				close(start)
				first, second := <-results, <-results
				require.NoError(t, first)
				require.NoError(t, second)
			} else {
				require.NoError(t, poller.ConfirmBilling(final))
				if order == "finish first" {
					assert.Equal(t, "pending", ojson.Get(get(t, 1, 3, task.TaskID), "newapi_billing.settlement").Str)
					require.NoError(t, task.ConfirmBilling(submit))
				}
			}
			require.NoError(t, task.ConfirmBilling(submit))
			require.NoError(t, poller.ConfirmBilling(final))
			poller.Quota = 70
			require.Error(t, poller.ConfirmBilling(final))
			require.Error(t, poller.WriteAdjustedQuota(80), "failed confirmation must not overwrite previous evidence")
			var stored model.Task
			require.NoError(t, db.First(&stored, task.ID).Error)
			assert.Equal(t, 80, stored.Quota)
			assert.True(t, stored.PrivateData.BillingSettlement.SubmissionConfirmed)
			assert.JSONEq(t, `{"saved":true}`, string(stored.PrivateData.PluginState))
			assert.Equal(t, "https://example.test/result", stored.PrivateData.ResultURL)
			savedRate := operation_setting.USDExchangeRate
			operation_setting.USDExchangeRate = 42
			t.Cleanup(func() { operation_setting.USDExchangeRate = savedRate; settings.IncludeUsage = true })
			body := get(t, 1, 3, task.TaskID)
			assert.JSONEq(t, `{"request_id":"opaque-submit","task_id":"`+task.TaskID+`","settlement":"settled","amount_cny":"0.001168","usage":{"image_count":2}}`, ojson.Get(body, "newapi_billing").Raw)
			assert.NotContains(t, body, "hidden-upstream")
			assert.NotContains(t, body, "private_data")
			settings.IncludeUsage = false
			assert.False(t, ojson.Get(get(t, 1, 3, task.TaskID), "newapi_billing.usage").Exists())
			assert.NotContains(t, get(t, 1, 4, task.TaskID), "newapi_billing")
			assert.NotContains(t, get(t, 1, 0, task.TaskID), "newapi_billing")
			assert.NotContains(t, get(t, 2, 3, task.TaskID), "newapi_billing")
		})
	}
}

func TestTaskBillingHostReceipts(t *testing.T) {
	db := setupTaskBillingDatabase(t)
	settings := enableResponseBilling(t)
	for _, tc := range []struct {
		path                                             string
		video, native, disabled, immediate, writeFailure bool
	}{
		{path: "/v1/tasks/render"},
		{path: "/v1/video/generations", immediate: true},
		{path: "/v1/videos", video: true},
		{path: "/v1/videos/source/remix"},
		{path: "/v1/tasks/custom", native: true},
		{path: "/v1/images/generations"},
		{path: "/v1/images/edits", immediate: true},
		{path: "/v1/responses", immediate: true},
		{path: "/v1/videos", disabled: true},
		{path: "/v1/tasks/confirmation-failure", immediate: true, writeFailure: true},
	} {
		t.Run(tc.path, func(t *testing.T) {
			settings.Enabled = !tc.disabled
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader("{}"))
			c.Set(common.RequestIdKey, "host-submit")
			if tc.native {
				c.Set(pluginruntime.ContextKeyPinnedRoute, pluginruntime.PinnedRoute{})
			}
			if tc.video {
				c.Set(pluginruntime.ContextKeyPinnedEndpoint, pluginruntime.PinnedEndpoint{Protocol: "openai_video", Operation: pluginruntime.HostProtocolOperation{Name: "create"}})
			}
			var events []string
			info := taskSubmissionRelayInfo(&taskSubmissionTestBilling{events: &events})
			info.PublicTaskID = model.GenerateTaskID()
			info.TokenId = 3
			info.PriceData.Quota = 50
			if tc.writeFailure {
				const name = "test:fail_submission_confirmation"
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register(name, func(tx *gorm.DB) {
					if cols, ok := tx.Statement.Dest.(map[string]any); ok && cols["private_data"] != nil {
						tx.AddError(assert.AnError)
					}
				}))
				t.Cleanup(func() { require.NoError(t, db.Callback().Update().Remove(name)) })
			}
			outcome, taskErr := executeTaskSubmissionWith(c, info, func(*gin.Context, *relaycommon.RelayInfo) (*relay.TaskSubmitResult, *dto.TaskError) {
				result := &relay.TaskSubmitResult{UpstreamTaskID: "upstream_private", Platform: "plugin", Quota: info.PriceData.Quota}
				if tc.immediate {
					result.Immediate = &relaycommon.TaskInfo{Status: model.TaskStatusSuccess}
				}
				return result, nil
			})
			require.Nil(t, taskErr)
			require.NotNil(t, outcome)
			assert.Equal(t, []string{"reserve", "settle"}, events)
			presentTaskSubmission(c, outcome)
			assert.Equal(t, 200, recorder.Code)
			body := recorder.Body.String()
			assert.Equal(t, info.PublicTaskID, ojson.Get(body, "id").Str)
			assert.Equal(t, "queued", ojson.Get(body, "status").Str)
			assert.NotContains(t, body, "upstream_private")
			var stored model.Task
			require.NoError(t, db.First(&stored, outcome.Task.ID).Error)
			if tc.disabled {
				assert.NotContains(t, body, "newapi_billing")
				assert.Nil(t, stored.PrivateData.BillingSettlement)
				return
			}
			require.NotNil(t, stored.PrivateData.BillingSettlement)
			assert.Equal(t, !tc.writeFailure, stored.PrivateData.BillingSettlement.SubmissionConfirmed)
			assert.Equal(t, info.PublicTaskID, ojson.Get(body, "newapi_billing.task_id").Str)
			assert.Equal(t, "host-submit", ojson.Get(body, "newapi_billing.request_id").Str)
			if tc.immediate && !tc.writeFailure {
				assert.Equal(t, "0.000730", ojson.Get(body, "newapi_billing.amount_cny").Str)
			} else {
				assert.Equal(t, "pending", ojson.Get(body, "newapi_billing.settlement").Str)
				assert.Equal(t, "null", ojson.Get(body, "newapi_billing.amount_cny").Raw)
			}
			if tc.video {
				assert.Equal(t, "video", ojson.Get(body, "object").Str)
			}
		})
	}
}
