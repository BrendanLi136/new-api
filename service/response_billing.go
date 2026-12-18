package service

import (
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/billingexpr"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
)

// ChatSettlement is the result of the original charge, independent of whether
// the consume log was enabled or its insertion succeeded.
type ChatSettlement struct {
	Quota           int
	InputTokens     int
	OutputTokens    int
	CacheReadTokens int
	MissingUsage    bool
	Fallback        bool
	Err             error
}

type ResponseBilling struct {
	RequestID  string                `json:"request_id"`
	TaskID     string                `json:"task_id,omitempty"`
	Settlement string                `json:"settlement"`
	AmountCNY  *string               `json:"amount_cny"`
	Usage      *ResponseBillingUsage `json:"usage,omitempty"`
}

type ResponseBillingUsage struct {
	InputTokens     *int `json:"input_tokens,omitempty"`
	OutputTokens    *int `json:"output_tokens,omitempty"`
	CacheReadTokens int  `json:"cache_read_tokens,omitempty"`
	ImageCount      *int `json:"image_count,omitempty"`
}

func validDisplayRates(unit, rate float64) bool {
	if !(unit > 0 && rate > 0) || math.IsInf(unit, 0) || math.IsInf(rate, 0) {
		common.SysError(common.LogText("response billing omitted: invalid quota unit or exchange rate"))
		return false
	}
	return true
}

func (b *ResponseBilling) settle(quota int, unit, rate float64) bool {
	if quota < 0 || quota > common.MaxQuota {
		common.SysError(common.LogText("response billing omitted: invalid final quota %d", quota))
		return false
	}
	amount := decimal.NewFromInt(int64(quota)).Mul(decimal.NewFromFloat(rate)).
		DivRound(decimal.NewFromFloat(unit), 6).StringFixed(6)
	b.Settlement, b.AmountCNY = "settled", &amount
	return true
}

// ChatResponseBilling is also used for an unwritten JSON error after billing
// preparation, where the final amount is deliberately unknown.
func ChatResponseBilling(settings operation_setting.ResponseBillingSnapshot, requestID string, result *ChatSettlement) *ResponseBilling {
	if !settings.Enabled || strings.TrimSpace(requestID) == "" || !validDisplayRates(settings.QuotaPerUnit, settings.USDExchangeRate) {
		return nil
	}
	view := &ResponseBilling{RequestID: requestID, Settlement: "pending"}
	if result == nil {
		return view
	}
	if result.Err != nil || result.Fallback || !view.settle(result.Quota, settings.QuotaPerUnit, settings.USDExchangeRate) {
		return nil
	}
	if settings.IncludeUsage && result.MissingUsage {
		// Without a usage object we can still have a prompt estimate, but
		// no evidence that the completion count really was zero.
		if result.InputTokens > 0 {
			view.Usage = &ResponseBillingUsage{InputTokens: &result.InputTokens}
		}
	} else if settings.IncludeUsage && result.InputTokens >= 0 && result.OutputTokens >= 0 {
		view.Usage = &ResponseBillingUsage{
			InputTokens: &result.InputTokens, OutputTokens: &result.OutputTokens,
			CacheReadTokens: max(result.CacheReadTokens, 0),
		}
	}
	return view
}

func NewTaskBillingSettlement(settings operation_setting.ResponseBillingSnapshot, snap *billingexpr.BillingSnapshot) *model.TaskBillingSettlement {
	if !settings.Enabled {
		return nil
	}
	if snap != nil {
		settings.QuotaPerUnit = snap.QuotaPerUnit
	}
	if !validDisplayRates(settings.QuotaPerUnit, settings.USDExchangeRate) {
		return nil
	}
	return &model.TaskBillingSettlement{
		Version:         model.TaskBillingSettlementVersion,
		QuotaPerUnit:    strconv.FormatFloat(settings.QuotaPerUnit, 'f', -1, 64),
		USDExchangeRate: strconv.FormatFloat(settings.USDExchangeRate, 'f', -1, 64),
	}
}

// TaskResponseBilling uses the submit request ID, never the current GET's.
// Only the submitting API token may read this field on a user-owned task.
func TaskResponseBilling(c *gin.Context, settings operation_setting.ResponseBillingSnapshot, task *model.Task) *ResponseBilling {
	saved, execution := task.PrivateData.BillingSettlement, task.PrivateData.Execution
	if !settings.Enabled || saved == nil || saved.Version != model.TaskBillingSettlementVersion ||
		execution == nil || strings.TrimSpace(execution.RequestID) == "" || strings.TrimSpace(task.TaskID) == "" {
		return nil
	}
	if c.Request.Method == http.MethodGet {
		if task.UserId <= 0 || c.GetInt("id") != task.UserId || task.PrivateData.TokenId <= 0 || c.GetInt("token_id") != task.PrivateData.TokenId {
			return nil
		}
	} else if c.Request.Method != http.MethodPost || c.GetString(common.RequestIdKey) != execution.RequestID {
		return nil
	}
	unit, unitErr := strconv.ParseFloat(saved.QuotaPerUnit, 64)
	rate, rateErr := strconv.ParseFloat(saved.USDExchangeRate, 64)
	if unitErr != nil || rateErr != nil {
		common.SysError(common.LogText("response billing omitted: invalid saved conversion parameters for task %s", task.TaskID))
		return nil
	}
	if !validDisplayRates(unit, rate) {
		return nil
	}
	view := &ResponseBilling{RequestID: execution.RequestID, TaskID: task.TaskID, Settlement: "pending"}
	if !saved.SubmissionConfirmed || !task.Status.Terminal() || task.Status != saved.FinalStatus ||
		saved.FinalQuota == nil || task.Quota != *saved.FinalQuota {
		return view
	}
	if !view.settle(task.Quota, unit, rate) {
		return nil
	}
	if count := saved.ImageCount; settings.IncludeUsage && count != nil && *count >= 0 && *count <= dto.MaxImageN {
		view.Usage = &ResponseBillingUsage{ImageCount: count}
	}
	return view
}

func PrivateBillingHeaders(header http.Header) {
	header.Set("Cache-Control", "private, no-store")
	header.Del("Content-Length")
	for _, key := range []string{"ETag", "Content-MD5", "Digest", "Content-Digest", "Repr-Digest"} {
		header.Del(key)
	}
}

// BillingObject keeps all other members (including duplicate keys and large
// integers) verbatim. A provider may return the reserved key more than once
// or spell it with JSON escapes. Never treat any of them as a settlement.
type BillingObject struct {
	Body     []byte
	Object   ojson.Result
	HasError bool
	Changed  bool
}

func ParseBillingObject(data []byte) BillingObject {
	obj := BillingObject{Body: data}
	if !ojson.ValidBytes(data) {
		return obj
	}
	// The view and the original bytes have the same lifetime. In particular,
	// avoid copying a potentially large response just to inspect its keys.
	root := ojson.GetBytesNoCopy(data, "@this")
	if !root.IsObject() {
		return obj
	}
	obj.Object = root
	for key, value := range root.All() {
		switch key.Str {
		case "newapi_billing":
			obj.Changed = true
		case "error":
			obj.HasError = obj.HasError || value.Type != ojson.Null
		}
	}
	if !obj.Changed {
		return obj
	}
	clean := make([]byte, 1, len(data))
	clean[0] = '{'
	for key, value := range root.All() {
		if key.Str == "newapi_billing" {
			continue
		}
		if len(clean) > 1 {
			clean = append(clean, ',')
		}
		clean = append(clean, key.Raw...)
		clean = append(clean, ':')
		clean = append(clean, value.Raw...)
	}
	obj.Body = append(clean, '}')
	return obj
}

func (obj BillingObject) WithBilling(view *ResponseBilling) []byte {
	if view == nil || !obj.Object.IsObject() {
		return obj.Body
	}
	raw, err := common.Marshal(view)
	if err == nil {
		updated, setErr := ojson.SetRawBytes(obj.Body, "newapi_billing", raw)
		if setErr == nil {
			return updated
		}
		err = setErr
	}
	common.SysError(common.LogText("could not encode response billing: %v", err))
	return obj.Body
}
