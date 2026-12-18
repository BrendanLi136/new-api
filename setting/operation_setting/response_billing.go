package operation_setting

import (
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/config"
)

type ResponseBillingSetting struct {
	Enabled      bool `json:"enabled"`
	IncludeUsage bool `json:"include_usage"`
}

var responseBilling = ResponseBillingSetting{IncludeUsage: true}

func init() {
	config.GlobalConfig.Register("response_billing", &responseBilling)
}

// ResponseBillingSnapshot freezes the display settings for one request.
// Never hold the options lock while waiting for an upstream or settling.
type ResponseBillingSnapshot struct {
	ResponseBillingSetting
	QuotaPerUnit    float64
	USDExchangeRate float64
}

func GetResponseBilling() ResponseBillingSnapshot {
	common.OptionMapRWMutex.RLock()
	defer common.OptionMapRWMutex.RUnlock()
	return ResponseBillingSnapshot{responseBilling, common.QuotaPerUnit, USDExchangeRate}
}
