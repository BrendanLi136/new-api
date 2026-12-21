package model

import (
	"bytes"
	"errors"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

const TaskBillingSettlementVersion = 1

// TaskBillingSettlement is private display evidence. A terminal task alone
// does not prove that either of the two independent settlements succeeded.
type TaskBillingSettlement struct {
	Version             int        `json:"version"`
	QuotaPerUnit        string     `json:"quota_per_unit"`
	USDExchangeRate     string     `json:"usd_exchange_rate"`
	SubmissionConfirmed bool       `json:"submission_confirmed"`
	FinalStatus         TaskStatus `json:"final_status,omitempty"`
	FinalQuota          *int       `json:"final_quota,omitempty"`
	ImageCount          *int       `json:"image_count,omitempty"`
}

// SQLite has one writer. Serialize these short read-modify-write transactions
// so a submission and its pollers cannot repeatedly invalidate each other's
// snapshots. Other SQLite writers may still require a fresh transaction.
var sqliteBillingMerge sync.Mutex

// withLockedBillingTask retries only the task-row merge. Neither charging
// nor plugin execution may be repeated after a SQLite snapshot conflict.
func (t *Task) withLockedBillingTask(merge func(*gorm.DB, *Task) error) error {
	if t.ID <= 0 {
		return errors.New("missing task primary key")
	}
	sqlite := common.UsingMainDatabase(common.DatabaseTypeSQLite)
	if sqlite {
		sqliteBillingMerge.Lock()
		defer sqliteBillingMerge.Unlock()
	}
	for attempt := 0; ; attempt++ {
		err := DB.Transaction(func(tx *gorm.DB) error {
			var latest Task
			if err := lockForUpdate(tx).Select("id", "status", "quota", "private_data").
				Where("id = ?", t.ID).Take(&latest).Error; err != nil {
				return err
			}
			return merge(tx, &latest)
		})
		var sqliteErr interface{ Code() int }
		if err == nil || attempt >= 7 || !sqlite ||
			!errors.As(err, &sqliteErr) {
			return err
		}
		// SQLITE_BUSY / SQLITE_LOCKED, including the extended snapshot codes.
		if code := sqliteErr.Code() & 0xff; code != 5 && code != 6 {
			return err
		}
		time.Sleep(time.Millisecond << attempt)
	}
}

// UpdateFromSnapshot keeps the status CAS and merges only changes to polling
// fields. A poll may have started before the submitter confirmed settlement.
func (t *Task) UpdateFromSnapshot(before TaskSnapshot) (bool, error) {
	return t.updateWithStatus(before.Status, &before)
}

func (t *Task) updateWithStatus(fromStatus TaskStatus, before *TaskSnapshot) (bool, error) {
	if t.PrivateData.BillingSettlement == nil {
		// Save would fall back to an upsert when the CAS matches no rows.
		result := DB.Model(t).Where("status = ?", fromStatus).Select("*").Updates(t)
		return result.Error == nil && result.RowsAffected > 0, result.Error
	}
	if fromStatus.Terminal() {
		return false, nil
	}
	var next Task
	var won bool
	err := t.withLockedBillingTask(func(tx *gorm.DB, latest *Task) error {
		won = false
		if latest.Status != fromStatus {
			return nil
		}
		next = *t
		next.PrivateData = latest.PrivateData
		if before == nil || t.PrivateData.ResultURL != before.ResultURL {
			next.PrivateData.ResultURL = t.PrivateData.ResultURL
		}
		if before == nil || !bytes.Equal(t.PrivateData.PluginState, before.PluginState) {
			next.PrivateData.PluginState = t.PrivateData.PluginState
		}
		if before == nil || t.PrivateData.PollFailures != before.PollFailures {
			next.PrivateData.PollFailures = t.PrivateData.PollFailures
		}
		columns := []string{"status", "progress", "submit_time", "start_time", "finish_time", "fail_reason", "data", "private_data", "updated_at"}
		if t.SubmitTime > 0 && t.SubmitTime < TaskRefundLegacyCutoff && t.Status == TaskStatusFailure && t.Quota == 0 {
			columns = append(columns, "quota")
		} else {
			next.Quota = latest.Quota
		}
		result := tx.Model(&next).Where("status = ?", fromStatus).Select(columns).Updates(&next)
		won = result.RowsAffected == 1
		return result.Error
	})
	if err != nil || !won {
		return false, err
	}
	*t = next
	return true, nil
}

// TaskBillingConfirmation records the evidence available to this caller.
// Only an immediate result may confirm both steps in the same transaction.
type TaskBillingConfirmation struct {
	Submission    bool
	Final         bool
	PreviousQuota int
	ImageCount    *int
}

func (t *Task) ConfirmBilling(update TaskBillingConfirmation) error {
	var saved *TaskBillingSettlement
	err := t.withLockedBillingTask(func(tx *gorm.DB, latest *Task) error {
		saved = latest.PrivateData.BillingSettlement
		if saved == nil || saved.Version != TaskBillingSettlementVersion {
			return errors.New("missing or unsupported task billing record")
		}
		changed := update.Submission && !saved.SubmissionConfirmed
		fields := map[string]any{}
		if update.Final {
			if !t.Status.Terminal() || t.Status != latest.Status || t.Quota < 0 || t.Quota > common.MaxQuota {
				return errors.New("invalid terminal task status or quota")
			}
			if saved.FinalQuota != nil || saved.FinalStatus != "" {
				if saved.FinalStatus != t.Status || saved.FinalQuota == nil || *saved.FinalQuota != t.Quota ||
					latest.Quota != t.Quota || (saved.ImageCount == nil) != (update.ImageCount == nil) ||
					(saved.ImageCount != nil && *saved.ImageCount != *update.ImageCount) {
					return errors.New("conflicting terminal task billing confirmation")
				}
			} else {
				if latest.Quota != update.PreviousQuota {
					return errors.New("task quota changed during settlement")
				}
				saved.FinalStatus = t.Status
				saved.FinalQuota = common.GetPointer(t.Quota)
				saved.ImageCount = update.ImageCount
				changed = true
				if latest.Quota != t.Quota {
					fields["quota"] = t.Quota
				}
			}
		}
		if !changed {
			return nil
		}
		if update.Submission {
			saved.SubmissionConfirmed = true
		}
		fields["private_data"] = latest.PrivateData
		result := tx.Model(&Task{}).Where("id = ? AND status = ? AND quota = ?", t.ID, latest.Status, latest.Quota).
			UpdateColumns(fields)
		if result.Error == nil && result.RowsAffected != 1 {
			return errors.New("task billing confirmation was not saved")
		}
		return result.Error
	})
	if err == nil {
		// Never publish evidence from a transaction that failed to commit.
		t.PrivateData.BillingSettlement = saved
	}
	return err
}

// WriteAdjustedQuota preserves the original write-back when a token update
// or the confirmation failed after funding moved. Never replay the payment.
func (t *Task) WriteAdjustedQuota(previous int) error {
	if t.PrivateData.BillingSettlement == nil {
		return t.UpdateQuota()
	}
	return t.withLockedBillingTask(func(tx *gorm.DB, latest *Task) error {
		if latest.Status != t.Status {
			return errors.New("task status changed during quota write-back")
		}
		if latest.Quota == t.Quota {
			return nil
		}
		saved := latest.PrivateData.BillingSettlement
		if latest.Quota != previous || saved == nil || saved.FinalQuota != nil || saved.FinalStatus != "" {
			return errors.New("task quota write-back conflict")
		}
		res := tx.Model(&Task{}).Where("id = ? AND status = ? AND quota = ?", t.ID, t.Status, previous).
			Update("quota", t.Quota)
		if res.Error == nil && res.RowsAffected != 1 {
			return errors.New("adjusted task quota was not saved")
		}
		return res.Error
	})
}
