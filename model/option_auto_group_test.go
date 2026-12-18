package model

import (
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResponseBillingOptions(t *testing.T) {
	initial := operation_setting.GetResponseBilling()
	assert.False(t, initial.Enabled)
	assert.True(t, initial.IncludeUsage)
	for _, key := range []string{"response_billing.enabled", "response_billing.include_usage"} {
		for _, invalid := range []string{"", "-1", "enabled", "null"} {
			assert.Error(t, validateOptionValue(key, invalid))
		}
		require.NoError(t, validateOptionValue(key, "true"))
		require.NoError(t, validateOptionValue(key, "false"))
	}
	previous := common.OptionMap
	common.OptionMap = map[string]string{}
	t.Cleanup(func() {
		require.NoError(t, updateOptionMap("response_billing.enabled", "false"))
		require.NoError(t, updateOptionMap("response_billing.include_usage", "true"))
		common.OptionMap = previous
	})
	require.NoError(t, updateOptionMap("response_billing.enabled", "true"))
	require.NoError(t, updateOptionMap("response_billing.include_usage", "false"))
	inFlight := operation_setting.GetResponseBilling()
	require.NoError(t, updateOptionMap("response_billing.enabled", "false"))
	assert.True(t, inFlight.Enabled)
	assert.False(t, inFlight.IncludeUsage)
	assert.False(t, operation_setting.GetResponseBilling().Enabled)
}

func TestValidateOptionValueRejectsInvalidMaxTokenAutoGroups(t *testing.T) {
	for _, value := range []string{"", "0", "-1", "1.5", "invalid"} {
		t.Run(value, func(t *testing.T) {
			assert.Error(t, validateOptionValue("MaxTokenAutoGroups", value))
		})
	}
	require.NoError(t, validateOptionValue("MaxTokenAutoGroups", "999999"))
}

func TestValidateOptionValueRejectsSystemTaskRetentionBelowOneDay(t *testing.T) {
	for _, value := range []string{"", "0", "-1", "1.5", "invalid"} {
		t.Run(value, func(t *testing.T) {
			assert.Error(t, validateOptionValue("system_task_setting.retention_days", value))
		})
	}
	require.NoError(t, validateOptionValue("system_task_setting.retention_days", "1"))
	require.NoError(t, validateOptionValue("system_task_setting.retention_days", "30"))
}
