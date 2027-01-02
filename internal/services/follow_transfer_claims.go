package services

import (
	"errors"
	"time"

	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	downloadpkg "github.com/yuanjing-hash/OhMyCine-Server/pkg/downloader"
	"gorm.io/gorm"
)

var errFollowImportCancelled = errors.New("follow import was cancelled")

// A cancelled job can still own a live writer. Use the same settled receipt
// or legacy no-I/O evidence for releasing episodes and restarting an import.
const settledCancelledTransferSQL = `(
	jobs.job_type='transfer' AND jobs.status='cancelled' AND jobs.finished_at IS NOT NULL
	AND jobs.lease_token_hash='' AND jobs.lease_expires_at IS NULL AND jobs.interrupt_status=''
	AND transfer.phase<>'completed' AND transfer.catalog_published_at IS NULL
	AND transfer.processed_files=0 AND transfer.cleanup_removed=0
	AND NOT EXISTS (SELECT 1 FROM media_managed_items m WHERE m.transfer_task_id=transfer.id)
	AND (EXISTS (SELECT 1 FROM catalog_physical_writes p WHERE p.owner_kind='transfer'
		AND p.owner_id=transfer.id AND p.job_id=jobs.id AND p.state='settled')
		OR EXISTS (SELECT 1 FROM transfer_tasks t WHERE t.id=transfer.id AND ` + catalogTransferTerminalNoIOSQL + `))
)`

// Keep the completed download and its source fingerprint. Only the current
// episode reservation is released, including the commit-before-attachment gap.
func releaseCancelledTransferClaims(tx *gorm.DB, subscriptionID, transferID string, now time.Time) error {
	claims := tx.Model(&models.FollowEpisodeClaim{}).Where("state IN ('queued','downloading')")
	if subscriptionID != "" {
		claims = claims.Where("subscription_id=?", subscriptionID)
	}
	if transferID != "" {
		claims = claims.Where("subscription_id=(SELECT d.follow_subscription_id FROM download_tasks d JOIN transfer_tasks t ON t.download_task_id=d.id WHERE t.id=?)", transferID)
	}
	cancelled := transferWithDownload(tx).Select("1").
		Where("download.phase=? AND download.follow_subscription_id=follow_episode_claims.subscription_id AND download.follow_resource_fingerprint=follow_episode_claims.resource_fingerprint", models.DownloadTaskStatusCompleted).
		Where("download.id=follow_episode_claims.download_task_id OR (follow_episode_claims.download_task_id IS NULL AND follow_episode_claims.state='queued')").
		Where(settledCancelledTransferSQL)
	if transferID != "" {
		cancelled = cancelled.Where("transfer.id=?", transferID)
	}
	return claims.Where("EXISTS (?)", cancelled).
		Updates(map[string]any{"state": "missing", "download_task_id": nil, "updated_at": now}).Error
}

// Retry owns the same transaction as the job state change. A replacement
// reservation on even one selected episode must roll the whole attempt back.
func reacquireTransferClaims(tx *gorm.DB, download models.DownloadTask, manifest downloadpkg.Manifest, now time.Time) error {
	if download.FollowSubscriptionID == "" {
		return nil
	}
	var subscriptions int64
	if err := tx.Model(&models.FollowSubscription{}).Where("id=?", download.FollowSubscriptionID).Count(&subscriptions).Error; err != nil || subscriptions == 0 {
		return err
	}
	facts, err := transferEpisodeFactsForManifest(download, manifest)
	if err != nil {
		return invalidDownloadIdentityReason("claim_intent", "episode_facts_mismatch")
	}
	for _, fact := range facts {
		if fact.Season == nil || fact.Episode == nil {
			return invalidDownloadIdentityReason("claim_intent", "episode_facts_mismatch")
		}
		result := tx.Model(&models.FollowEpisodeClaim{}).
			Where("subscription_id=? AND season_number=? AND episode_number=?", download.FollowSubscriptionID, *fact.Season, *fact.Episode).
			Where("(download_task_id IS NULL AND state IN ('missing','failed')) OR (download_task_id=? AND state='downloading')", download.ID).
			Updates(map[string]any{"state": "downloading", "download_task_id": download.ID, "resource_fingerprint": download.FollowResourceFingerprint,
				"run_id": gorm.Expr("CASE WHEN resource_fingerprint=? THEN run_id END", download.FollowResourceFingerprint), "updated_at": now})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return appError(CodeQueueStateConflict, "所选剧集已入库或已有其他追更任务，请查看最新订阅进度", nil)
		}
	}
	return nil
}
