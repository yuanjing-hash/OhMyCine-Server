package services

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	downloadpkg "github.com/yuanjing-hash/OhMyCine-Server/pkg/downloader"
	"gorm.io/gorm"
)

// The list, detail and retry transaction use the same original selection.
// Don't load manifests for active transfers or unrelated failed jobs.
const transferRetryColumns = `
	transfer.id, transfer.download_task_id, jobs.status AS job_status,
	download.scrape_title, download.scrape_media_type, download.scrape_year,
	download.scrape_season AS retry_season, download.identity_locked, download.phase AS download_phase,
	CASE WHEN jobs.status='cancelled' OR (jobs.status='failed' AND download.follow_subscription_id<>'')
		THEN transfer.manifest_json ELSE '' END AS retry_manifest_json,
	CASE WHEN jobs.status='cancelled' THEN (
		jobs.history_cleared_at IS NULL AND jobs.owner_id=transfer.owner_id AND download.owner_id=transfer.owner_id
		AND EXISTS (SELECT 1 FROM jobs original WHERE original.id=download.job_id AND original.owner_id=download.owner_id AND original.status='completed')
		AND (` + settledCancelledTransferSQL + `)
	) ELSE 0 END AS retry_settled`

func transferWithDownload(db *gorm.DB) *gorm.DB {
	return db.Table("transfer_tasks AS transfer").
		Joins("JOIN download_tasks AS download ON download.id = transfer.download_task_id").
		Joins("JOIN jobs ON jobs.id = transfer.job_id")
}

func transferYearConflictHint(manifest downloadpkg.Manifest, download models.DownloadTask) string {
	if year, conflict := transferSourceYearConflict(manifest, download); conflict {
		return fmt.Sprintf("源文件标注为 %d 年，与目标作品的 %d 年不符。请保留原文件，重新选择对应版本的资源。", year, *download.ScrapeYear)
	}
	return ""
}

func (row transferProjectionRow) importRetry() (downloadpkg.Manifest, string) {
	var manifest downloadpkg.Manifest
	if row.JobStatus == models.JobStatusCancelled && row.DownloadPhase != models.DownloadTaskStatusCompleted {
		return manifest, "原下载未完成或已取消，无法单独恢复入库。"
	}
	if row.RetryManifestJSON == "" || json.Unmarshal([]byte(row.RetryManifestJSON), &manifest) != nil || !manifest.Complete || len(manifest.Files) == 0 {
		if row.JobStatus == models.JobStatusCancelled {
			return manifest, "没有完整的原下载文件清单，无法重新入库。"
		}
		return manifest, ""
	}
	download := models.DownloadTask{
		ScrapeTitle: row.ScrapeTitle, ScrapeMediaType: row.ScrapeMediaType, ScrapeYear: row.ScrapeYear,
		ScrapeSeason: row.RetrySeason, IdentityLocked: row.IdentityLocked,
	}
	if hint := transferYearConflictHint(manifest, download); hint != "" {
		return manifest, hint
	}
	if row.JobStatus == models.JobStatusCancelled && !row.RetrySettled {
		return manifest, "原任务尚未完整收尾或已有写入，无法直接重新入库。"
	}
	return manifest, ""
}

func (s *QueueService) projectImportRetry(actor Actor, row *transferProjectionRow, access jobResourceAccess) {
	if row.JobStatus != models.JobStatusCancelled && row.JobStatus != models.JobStatusFailed {
		return
	}
	_, row.RetryImportHint = row.importRetry()
	row.CanRetryImport = row.JobStatus == models.JobStatusCancelled && row.RetryImportHint == "" &&
		s.canControl(actor, &row.OwnerID) && access.canContinue(actor, "transfer")
}

func prepareTransferRetryTx(tx *gorm.DB, job models.Job, now time.Time) error {
	var row transferProjectionRow
	if err := transferWithDownload(tx).Select(transferRetryColumns).Where("transfer.job_id = ?", job.ID).Scan(&row).Error; err != nil {
		return err
	}
	if row.ID == "" {
		return appError(CodeQueueStateConflict, "原入库或下载记录不存在", nil)
	}
	manifest, hint := row.importRetry()
	if hint != "" {
		return appError(CodeQueueStateConflict, hint, nil)
	}
	if job.Status != models.JobStatusCancelled {
		return nil
	}

	var download models.DownloadTask
	if err := tx.First(&download, "id = ?", row.DownloadTaskID).Error; err != nil {
		return err
	}
	if err := reacquireTransferClaims(tx, download, manifest, now); err != nil {
		return err
	}
	// Preserve the original job, manifest and provider checkpoints. Only
	// reset the terminal projection, without creating another download.
	return tx.Model(&models.TransferTask{}).Where("id = ?", row.ID).Updates(map[string]any{
		"phase": models.TransferTaskStatusQueued, "finished_at": nil, "last_error_code": "", "updated_at": now,
	}).Error
}
