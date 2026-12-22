package services

import (
	"context"
	"errors"
	"path"
	"time"

	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	"gorm.io/gorm"
)

// A rejected retry must never replace the checkpoint of the writer it lost
// to. Start the directory plan and enter the original claim in one commit.
func (w *TransferWorker) beginCloudDirectoryChecks(ctx context.Context, job ClaimedJob, task *models.TransferTask, state *cloudTransferState, summary string, total int) (CatalogPhysicalWritePermit, error) {
	var permit CatalogPhysicalWritePermit
	if task.CloudStateJSON == "" {
		state.DirectoryOnly = true
	}
	encoded, err := encodeCloudTransferState(*state)
	if err != nil {
		return permit, cloudTransferError("transfer_state_persist_failed", true, err)
	}
	if pending, ok := w.pendingCloudExits.Load(task.ID); ok {
		if err := w.retryCloudTransferExit(ctx, pending.(CatalogPhysicalWritePermit)); err != nil {
			return permit, cloudTransferError("transfer_state_persist_failed", true, err)
		}
	}
	processed := completedCloudItems(*state)
	code := "transfer_write_admission_failed"
	err = w.service.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		permit, err = EnterCatalogPhysicalWriteTx(tx, CatalogPhysicalWriteInput{LibraryID: task.LibraryID, OwnerKind: CatalogPhysicalTransfer, OwnerID: task.ID, Job: &job})
		if err != nil {
			return err
		}
		if permit.resuming && task.CloudStateJSON == "" {
			// A previous writer whose checkpoint was cleared by an older
			// re-verification cannot prove it stopped before file operations.
			return ErrCatalogFence
		}
		code = "transfer_state_persist_failed"
		result := tx.Model(&models.TransferTask{}).Where("id=? AND cloud_state_json=? AND manifest_json=? AND phase<>?", task.ID, task.CloudStateJSON, task.ManifestJSON, models.TransferTaskStatusCompleted).
			Updates(map[string]any{"cloud_state_json": encoded, "phase": models.TransferTaskStatusCheckingDirectories, "plan_summary_json": summary, "total_files": total, "processed_files": processed, "finished_at": nil, "updated_at": time.Now().UTC()})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrCatalogFence
		}
		return nil
	})
	if err != nil {
		return permit, cloudTransferError(code, true, err)
	}
	task.CloudStateJSON, task.Phase, task.PlanSummaryJSON = encoded, models.TransferTaskStatusCheckingDirectories, summary
	task.TotalFiles, task.ProcessedFiles = total, processed
	return permit, nil
}

// Keep only an actual exit callback's permit. A stopped Job or expired lease
// cannot stand in for a joined writer. Restart has its own OS-lock proof.
func (w *TransferWorker) ackCloudTransferExit(permit CatalogPhysicalWritePermit) {
	if err := quiesceCatalogPhysicalWrite(w.service.db, permit, w.service.log); err != nil {
		w.pendingCloudExits.Store(permit.evidence.OwnerID, permit)
	}
}

func (w *TransferWorker) retryCloudTransferExit(ctx context.Context, permit CatalogPhysicalWritePermit) error {
	err := w.service.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return QuiesceCatalogPhysicalWriteTx(tx, permit)
	})
	if err != nil && !errors.Is(err, ErrCatalogFence) && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	w.pendingCloudExits.CompareAndDelete(permit.evidence.OwnerID, permit)
	return nil
}

// A terminal directory-only attempt can close its physical receipt, without
// changing the stopped job, publishing files, or resuming provider operations.
func settleStoppedCloudTransferTx(tx *gorm.DB, job models.Job, taskID string) error {
	if job.Status != models.JobStatusFailed && job.Status != models.JobStatusCancelled {
		return nil
	}
	var proof models.CatalogPhysicalWrite
	result := tx.Where("owner_kind=? AND owner_id=? AND job_id=? AND state='quiescent' AND job_lease_hash<>'' AND runtime_id<>''", CatalogPhysicalTransfer, taskID, job.ID).Limit(1).Find(&proof)
	if result.Error != nil || result.RowsAffected == 0 {
		return result.Error
	}
	var task models.TransferTask
	result = tx.Table("transfer_tasks t").Select("t.*").Joins("JOIN download_tasks d ON d.id=t.download_task_id").
		Where("t.id=? AND t.job_id=? AND t.owner_id=? AND t.library_id=?", taskID, job.ID, job.OwnerID, proof.LibraryID).
		Where("t.execution_location='server' AND d.execution_location='server' AND t.route_kind=? AND t.route_kind=d.transfer_route_kind", models.TransferRouteSameSourceProvider).
		Where("t.processed_files=0 AND t.finished_at IS NULL AND t.catalog_published_at IS NULL AND t.cleanup_removed=0 AND t.cleanup_error_code=''").
		Where("NOT EXISTS(SELECT 1 FROM media_managed_items m WHERE m.transfer_task_id=t.id)").Limit(1).Find(&task)
	if result.Error != nil || result.RowsAffected == 0 {
		return result.Error
	}
	if proof.OwnerDigest != catalogPhysicalDigest(catalogTransferIdentityDigest(task), uintID(task.LibraryID), uintID(task.OwnerID)) {
		return nil
	}
	state, err := decodeCloudTransferState(task.CloudStateJSON)
	if err != nil || state.Directories["."] == "" || len(state.Items) != 0 || state.BatchIntent != nil || state.TempDirectoryID != "" || state.ManagedRoot != "" || len(state.Materialized) != 0 {
		return nil
	}
	if !state.DirectoryOnly && !legacyIncompleteDirectoryPlan(task, state, proof.Revision) {
		return nil
	}
	now := time.Now().UTC()
	return tx.Model(&models.CatalogPhysicalWrite{}).
		Where("id=? AND revision=? AND state='quiescent' AND runtime_id=? AND job_lease_hash=? AND owner_digest=?", proof.ID, proof.Revision, proof.RuntimeID, proof.JobLeaseHash, proof.OwnerDigest).
		Updates(map[string]any{"state": "settled", "settled_at": now, "updated_at": now}).Error
}

// Old retries could rewrite the phase before failing admission. On the first
// entry (admitted revision 1 -> entered revision 2), a missing target parent
// proves the directory loop never finished, even if a later retry reset phase.
func legacyIncompleteDirectoryPlan(task models.TransferTask, state cloudTransferState, revision uint64) bool {
	if revision != 2 || task.Phase != models.TransferTaskStatusCheckingDirectories {
		return false
	}
	plan, err := decodeTransferPlanSummary(task.PlanSummaryJSON)
	if err != nil || plan == nil || plan.TotalFiles != task.TotalFiles || plan.CompletedFiles != 0 || plan.SkippedFiles != 0 {
		return false
	}
	incomplete := false
	for _, item := range plan.Items {
		if item.Result != "planned" {
			return false
		}
		if state.Directories[path.Dir(item.RelativePath)] == "" {
			incomplete = true
		}
	}
	return incomplete
}
