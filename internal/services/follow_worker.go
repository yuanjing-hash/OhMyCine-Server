package services

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	serverlog "github.com/yuanjing-hash/OhMyCine-Server/internal/logging"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/mediarecognition"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/cloud"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type FollowEpisodeCoordinate struct {
	Season  int `json:"season"`
	Episode int `json:"episode"`
}

type followCandidate struct {
	SiteID                uint
	SitePriority          int
	Item                  SiteSearchResult
	Season                int
	Episodes              []int
	CompleteSeason        bool
	EpisodeBoundsDeclared bool
	Fingerprint           string
	QualityRank           int
	SubtitleRank          int
	AcquisitionTier       int
}

type FollowSearchWorker struct {
	follows            *FollowService
	sites              *SiteService
	preparationTimeout time.Duration
}

const maxFollowCandidateAttempts = 50
const followCandidatePreparationTimeout = 2 * time.Minute
const followCandidateRecheckTimeout = 65 * time.Second

var followEpisodeRangePattern = regexp.MustCompile(`(?i)S(\d+)E(\d+)(?:[-~～‐‑‒–—](?:S(\d+))?E?|E)(\d+)`)
var followEpisodeMarkerPattern = regexp.MustCompile(`(?i)(?:S\s*\d+\s*[ ._-]*)?E(?:P(?:ISODES?)?)?\s*\d+|\d+x\d+|第\s*[0-9零〇一二两兩三四五六七八九十百千]{1,12}\s*[集话話]|S\s*\d+`)
var followEpisodeContinuationPattern = regexp.MustCompile(`(?i)^\s*[-~～‐‑‒–—]\s*(?:S\d+\s*)?E?\s*\d+(?:[^[:alnum:]]|$)`)
var followCompleteSeasonPattern = regexp.MustCompile(`(?i)(?:complete(?:[ ._-]*(?:season|pack))?|season[ ._-]*pack|全集|全季)`)

func NewFollowSearchWorker(follows *FollowService, sites *SiteService) *FollowSearchWorker {
	return &FollowSearchWorker{follows: follows, sites: sites}
}

func (w *FollowSearchWorker) Run(ctx context.Context, runtime JobRuntime, job ClaimedJob) (result WorkerResult) {
	var payload followJobPayload
	if err := json.Unmarshal([]byte(job.Job.PayloadJSON), &payload); err != nil || payload.RunID == "" || payload.SubscriptionID == "" {
		return WorkerResult{ErrorCode: CodeInvalidRequest, ErrorMessage: "追更任务参数无效"}
	}
	var run models.FollowRun
	if err := w.follows.db.First(&run, "id = ? AND job_id = ?", payload.RunID, job.Job.ID).Error; err != nil {
		if err == gorm.ErrRecordNotFound {
			// Deleting a subscription cascades its run records but intentionally
			// leaves unrelated queue history intact. A later claim of that stale
			// Job is a safe no-op, not a retryable failure.
			return WorkerResult{}
		}
		return WorkerResult{ErrorCode: CodeFollowNotFound, ErrorMessage: "追更运行记录不存在"}
	}
	start := w.follows.now()
	started := time.Now()
	stats := &followBusinessStats{sites: map[uint]bool{}}
	ctx = context.WithValue(ctx, followBusinessStatsKey{}, stats)
	ctx = serverlog.WithBusinessFields(ctx, map[string]any{"job_id": job.Job.ID, "user_id": run.OwnerID, "follow_id": run.SubscriptionID, "follow_run_id": run.ID})
	defer func() { w.recordRunEnd(ctx, runtime, run, started, stats, result) }()
	w.record(ctx, "follow.start", "start", "started", "开始本轮追更，先检查当前权限、目标库与已播季集覆盖状态", map[string]any{"trigger": run.Trigger})
	if err := w.follows.db.Model(&run).Updates(map[string]any{"status": models.FollowRunRunning, "started_at": start, "updated_at": start}).Error; err != nil {
		return followPersistFailure()
	}
	w.follows.publish("follow.running", run.OwnerID, run.JobID, models.FollowRunRunning)
	var subscription models.FollowSubscription
	if err := w.follows.db.First(&subscription, "id = ?", payload.SubscriptionID).Error; err != nil {
		return w.stopRun(run, models.FollowRunStale, "follow_deleted", "订阅已删除")
	}
	if !followRunExecutable(subscription, run.LifecycleRevision) {
		return w.stopRun(run, models.FollowRunCancelled, "follow_paused", "订阅已暂停")
	}
	actor, err := w.follows.authorization.Resolve(run.OwnerID)
	if err != nil {
		return w.block(run, subscription, "follow_owner_unavailable", "订阅用户或权限不可用")
	}
	var snapshot FollowExecutionSnapshot
	if err := json.Unmarshal([]byte(run.ExecutionSnapshotJSON), &snapshot); err != nil {
		return w.block(run, subscription, CodeFollowConfigurationInvalid, "订阅执行快照无效")
	}
	if snapshot, _, err = w.follows.validateSnapshotWithRoutes(actor, subscription.TMDBID, snapshot, false); err != nil {
		return w.block(run, subscription, ErrorCode(err), ErrorMessage(err))
	}
	ctx = serverlog.WithBusinessFields(ctx, map[string]any{"library_id": snapshot.MediaLibraryID})
	w.record(ctx, "follow.plan", "coverage", "planned", fmt.Sprintf("追更作品：%s；配置 %d 个站点、%d 个季，单轮最多选择 %d 个资源；先核对缺集后再查询站点", serverlog.BusinessDisplayName(subscription.Title), len(snapshot.SiteIDs), len(snapshot.Seasons), snapshot.MaxResourcesPerRun), map[string]any{"title": subscription.Title, "planned_sites_count": len(snapshot.SiteIDs)})
	coverage, err := w.follows.coverage.Coverage(ctx, actor, "tv", subscription.TMDBID)
	if err != nil {
		return w.block(run, subscription, ErrorCode(err), ErrorMessage(err))
	}
	current, err := w.currentSubscription(subscription.ID)
	if err != nil || !followRunExecutable(current, run.LifecycleRevision) {
		return w.stopRun(run, models.FollowRunCancelled, "follow_inactive", "订阅已暂停或删除")
	}
	if coverage.TV == nil {
		return w.waitForCoverage(run, subscription, snapshot, "媒体库覆盖率暂不可用，将按计划重新检查", 0)
	}
	selectedSeasons := map[int]struct{}{}
	for _, season := range snapshot.Seasons {
		selectedSeasons[season] = struct{}{}
	}
	missing := map[[2]int]struct{}{}
	seenSeasons := map[int]MediaCoverageSeason{}
	target, present, unknown := 0, 0, 0
	uncertain := mediaCoverageUncertainty{}
	for _, season := range coverage.TV.Seasons {
		if _, ok := selectedSeasons[season.SeasonNumber]; !ok {
			continue
		}
		seenSeasons[season.SeasonNumber] = season
		uncertain.Library += season.uncertainty.Library
		uncertain.AirDate += season.uncertainty.AirDate
		uncertain.Metadata += season.uncertainty.Metadata
		uncertain.Seasons += season.uncertainty.Seasons
		for _, episode := range season.Episodes {
			switch episode.Status {
			case "present":
				target++
				present++
				if err := w.upsertImported(subscription.ID, season.SeasonNumber, episode.EpisodeNumber); err != nil {
					return followPersistFailure()
				}
			case "missing":
				target++
				missing[[2]int{season.SeasonNumber, episode.EpisodeNumber}] = struct{}{}
			case "unknown":
				unknown++
			}
		}
		unknown += season.Counts.Unknown - countEpisodeStatus(season.Episodes, "unknown")
	}
	if len(seenSeasons) != len(selectedSeasons) {
		return w.waitForCoverage(run, subscription, snapshot, "所选季的 TMDB 信息暂不可用，将按计划重新检查", unknown)
	}
	missingBeforeClaims := len(missing)
	missing, err = w.excludeClaimedDownloads(ctx, subscription.ID, missing)
	if err != nil {
		return followPersistFailure()
	}
	missingCoordinates := coordinateList(missing)
	w.record(ctx, "follow.coverage", "coverage", "confirmed", fmt.Sprintf("覆盖检查：已播目标 %d 集，在库 %d 集，已有下载占用 %d 集，明确待补 %d 集，未知 %d 集；本轮待补：%s", target, present, missingBeforeClaims-len(missing), len(missing), unknown, followEpisodeDisplay(missingCoordinates)), map[string]any{"total_count": target, "present_count": present, "active_count": missingBeforeClaims - len(missing), "missing_count": len(missing), "uncertain_count": unknown})
	if len(missingCoordinates) > 0 {
		w.follows.publish("follow.missing_found", run.OwnerID, run.JobID, models.FollowRunRunning)
	}
	missingRaw, _ := json.Marshal(missingCoordinates)
	now := w.follows.now()
	if err := w.follows.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&models.FollowRun{}).Where("id = ?", run.ID).Updates(map[string]any{"missing_snapshot_json": string(missingRaw), "updated_at": now}).Error; err != nil {
			return err
		}
		return tx.Model(&models.FollowSubscription{}).
			Where("id = ? AND revision = ? AND lifecycle_revision = ? AND status <> ?", subscription.ID, run.SubscriptionRevision, run.LifecycleRevision, models.FollowStatusPaused).
			Updates(map[string]any{"progress_target": target, "progress_present": present, "progress_missing": target - present, "last_run_id": run.ID, "last_run_at": now, "poster_ref": followPosterRef(subscription.PosterRef, coverage.PosterRef), "updated_at": now}).Error
	}); err != nil {
		return followPersistFailure()
	}
	if len(missing) == 0 {
		if target > present {
			return w.finish(run, subscription, models.FollowRunSubmitted, models.FollowStatusActive, "", "", snapshot, 0, 0, map[string]int{"active_claims": target - present, "coverage_unknown": unknown})
		}
		if unknown > 0 || uncertain.Seasons > 0 {
			return w.waitForCoverage(run, subscription, snapshot, followCoverageWaitMessage(uncertain), unknown, uncertain)
		}
		status := models.FollowStatusActive
		finished := true
		for _, season := range seenSeasons {
			finished = finished && season.Finished && season.Counts.Total > 0 && season.Counts.Present == season.Counts.Total
		}
		if finished {
			status = models.FollowStatusCompleted
		}
		return w.finish(run, subscription, models.FollowRunCompleted, status, "", "", snapshot, 0, 0, map[string]int{})
	}
	if unknown > 0 {
		w.record(ctx, "follow.coverage_uncertain", "coverage", "skipped", fmt.Sprintf("另有 %d 集的播出或在库状态尚未确认，本轮跳过这些剧集，只搜索 %d 集明确缺集", unknown, len(missing)), map[string]any{"uncertain_count": unknown, "missing_count": len(missing)})
	}
	progress := float64(20)
	processed, total := int64(1), int64(4)
	_ = runtime.Heartbeat(&progress, &processed, &total, nil, nil)
	checkpoint, err := w.preparationCheckpoint(ctx, run, subscription, job.Job, missingCoordinates)
	if err != nil || runtime.Checkpoint(checkpoint) != nil {
		return followPersistFailure()
	}
	searchCtx, stopSearch := context.WithTimeoutCause(context.WithValue(ctx, followSearchBudgetKey{}, true), w.sites.searchPolicyValue().Follow, errors.New(CodeSearchBudget))
	candidates, queryNames, filterSummary := w.searchCandidates(searchCtx, actor, subscription, snapshot, missing, seenSeasons)
	if unknown > 0 {
		filterSummary["coverage_unknown"] = unknown
		addFollowCoverageReasons(filterSummary, uncertain)
	}
	if searchCtx.Err() != nil && ctx.Err() == nil {
		filterSummary["search_incomplete"]++
	}
	stopSearch()
	if ctx.Err() != nil {
		return w.stopRun(run, models.FollowRunCancelled, "follow_cancelled", "追更任务已取消")
	}
	w.record(ctx, "follow.selection", "selection", "confirmed", fmt.Sprintf("身份与订阅规则过滤后 %d 个候选；逐一核对路线与实际缺集文件，单轮最多接受 %d 个资源", len(candidates), snapshot.MaxResourcesPerRun), map[string]any{"candidates": len(candidates), "reason_counts": filterSummary})
	if len(candidates) == 0 {
		if filterSummary["site_error"] > 0 || filterSummary["site_incomplete"] > 0 || filterSummary["search_incomplete"] > 0 {
			return w.finish(run, subscription, models.FollowRunFailed, models.FollowStatusActive, "follow_search_incomplete", "本轮部分或全部站点搜索未完成，不能确定没有匹配资源", snapshot, queryNames, len(candidates), filterSummary)
		}
		return w.finish(run, subscription, models.FollowRunNoMatch, models.FollowStatusActive, "", "", snapshot, queryNames, len(candidates), filterSummary)
	}
	progress = 70
	processed = 3
	_ = runtime.Heartbeat(&progress, &processed, &total, nil, nil)
	submitted := 0
	submitFailures := 0
	lastSubmitMessage := ""
	retryObserved := []followRetryObservation{}
	preparationObserved := []followRetryObservation{}
	candidateBudgetReached := false
	pool := append([]followCandidate(nil), candidates...)
	sort.SliceStable(pool, func(i, j int) bool { return followCandidateLess(pool[i], pool[j]) })
	pool = continueFollowCandidates(pool, checkpoint.PreparationAfter)
	ready := []preparedFollowCandidate{}
	preparationTokens := map[string]struct{}{}
	defer func() {
		for token := range preparationTokens {
			// A candidate popped for submission can still fail a fresh readiness,
			// route or permission check. Retire all unused preparations, not only
			// those left in the ready list; reserved unknown handoffs stay pinned.
			w.sites.discardContentPreparation(actor, token)
		}
	}()
	preparationTimeout := w.preparationTimeout
	if preparationTimeout <= 0 {
		preparationTimeout = followCandidatePreparationTimeout
	}
	prepareCtx, stopPreparation := context.WithTimeout(ctx, preparationTimeout)
	defer stopPreparation()
	attempted := 0
	deferredChecks := 0
	for submitted < snapshot.MaxResourcesPerRun {
		// The final failed preparation can exhaust the pool. Preserve a stop
		// that occurred during that read before treating exhaustion as no match.
		if ctx.Err() != nil {
			return w.stopRun(run, models.FollowRunCancelled, "follow_cancelled", "追更任务已取消")
		}
		current, err := w.currentSubscription(subscription.ID)
		if err != nil || !followRunExecutable(current, run.LifecycleRevision) {
			return w.stopRun(run, models.FollowRunCancelled, "follow_inactive", "订阅已暂停或删除")
		}
		if len(ready) == 0 && len(pool) > 0 && attempted < maxFollowCandidateAttempts && prepareCtx.Err() == nil {
			window := min(len(pool), maxFollowCandidateAttempts-attempted)
			if snapshot.Filters.AcquisitionPreference == FollowAcquisitionTransferFirst {
				// Prepare the preferred tier first within the existing total budget.
				// Failed read-only shares may fall through; uncertain writes may not.
				for index := 1; index < window; index++ {
					if pool[index].AcquisitionTier != pool[0].AcquisitionTier {
						window = index
						break
					}
				}
			}
			batch := append([]followCandidate(nil), pool[:window]...)
			pool = pool[window:]
			prepared := w.prepareFollowCandidates(prepareCtx, actor, snapshot, batch, missing)
			for index, item := range prepared {
				if item.Started {
					attempted++
					if isCloudShareSource(batch[index].Item.SourceKind) {
						filterSummary["share_checks_started"]++
					}
					checkpoint.PreparationAfter = &followCandidatePosition{Fingerprint: batch[index].Fingerprint, Season: batch[index].Season}
				}
				if item.ContentSelectionToken != "" {
					preparationTokens[item.ContentSelectionToken] = struct{}{}
				}
				if item.Deferred {
					deferredChecks++
					if item.Started {
						filterSummary["candidate_checks_interrupted"]++
					}
					continue
				}
				if item.Err != nil {
					if ErrorCode(item.Err) == codeContentNoMissingFiles {
						filterSummary["no_missing_coverage"]++
						if isCloudShareSource(item.Candidate.Item.SourceKind) {
							filterSummary["share_selection_failed"]++
						}
						w.record(ctx, "follow.content_no_missing_files", "selection", "skipped", "已完整检查，该资源没有符合本次缺集及字幕策略的实际文件", nil)
						continue
					}
					if rejectedFollowContent(item.Err) {
						filterSummary["content_rejected"]++
						w.record(ctx, "follow.content_rejected", "selection", "skipped", "实际文件元数据未通过安全校验，未创建下载任务", map[string]any{"error_code": ErrorCode(item.Err), "site_id": item.Candidate.SiteID})
						continue
					}
					observed := &preparationObserved
					if item.Stage == "route" {
						submitFailures++
						filterSummary["submit_failed"]++
						observed = &retryObserved
					} else {
						countFollowContentFailure(filterSummary, item.Err)
					}
					if isCloudShareSource(item.Candidate.Item.SourceKind) {
						filterSummary["share_selection_failed"]++
					}
					lastSubmitMessage = safeErrorMessage(item.Err, "资源实际文件或入库路线未能核实")
					observeFollowRetry(observed, item.Err, item.Candidate, lastSubmitMessage)
					w.sites.discardContentPreparation(actor, item.ContentSelectionToken)
					if item.Stage == "route" {
						w.record(ctx, "follow.route_unavailable", "route", "failed", "资源未提交：下载器与目标媒体库路线未能核实，继续检查其他候选", map[string]any{"error_code": ErrorCode(item.Err), "site_id": item.Candidate.SiteID})
					} else {
						w.record(ctx, "follow.content_preparation_failed", "selection", "waiting", "实际文件、缺集或字幕未能核实，未提交下载；继续检查其他候选", map[string]any{"error_code": ErrorCode(item.Err), "site_id": item.Candidate.SiteID})
					}
				} else {
					ready = append(ready, item)
				}
			}
			checkpoint.Stage, checkpoint.Selected = "selection", nil
			if err := runtime.Checkpoint(checkpoint); err != nil {
				return followPersistFailure()
			}
			// Always re-check cancellation/lifecycle after the bounded read batch.
			continue
		}
		preparedCandidates := make([]followCandidate, 0, len(ready))
		for _, item := range ready {
			preparedCandidates = append(preparedCandidates, item.Candidate)
		}
		selected := selectFollowCandidates(preparedCandidates, missing, 1)
		if len(selected) == 0 {
			if len(ready) > 0 {
				for _, item := range ready {
					w.sites.discardContentPreparation(actor, item.ContentSelectionToken)
				}
				ready = nil
				if len(pool) > 0 && attempted < maxFollowCandidateAttempts && prepareCtx.Err() == nil {
					continue
				}
			}
			if (len(pool) > 0 || deferredChecks > 0) && (attempted >= maxFollowCandidateAttempts || prepareCtx.Err() != nil && ctx.Err() == nil) {
				filterSummary["candidate_budget"]++
				if attempted >= maxFollowCandidateAttempts {
					filterSummary["candidate_count_limit"] = 1
				} else {
					filterSummary["candidate_time_limit"] = 1
				}
				candidateBudgetReached = true
			}
			break
		}
		candidate := selected[0]
		var prepared preparedFollowCandidate
		for index, item := range ready {
			if item.Candidate.Fingerprint == candidate.Fingerprint && item.Candidate.Season == candidate.Season {
				prepared = item
				ready = append(ready[:index], ready[index+1:]...)
				break
			}
		}
		stats.mu.Lock()
		stats.chosen++
		stats.mu.Unlock()
		checkpoint.Stage, checkpoint.Selected = "submit", candidateFingerprints(selected)
		if err := runtime.Checkpoint(checkpoint); err != nil {
			return followPersistFailure()
		}
		candidateCtx := serverlog.WithBusinessFields(ctx, map[string]any{"site_id": candidate.SiteID, "resource_name": candidate.Item.Title, "season": candidate.Season})
		blocked, gateErr := followReadinessBlocked(w.follows.db, subscription.ID)
		if gateErr != nil {
			return WorkerResult{ErrorCode: CodeConflict, ErrorMessage: "无法确认目标媒体库是否准备好"}
		}
		if blocked {
			w.record(candidateCtx, "follow.wait", "submit", "waiting", "目标媒体库尚未准备好，保留本轮进度，暂不提交资源", map[string]any{"error_code": "media_library_not_ready"})
			next := time.Now().UTC()
			return WorkerResult{RetryAt: &next, ErrorCode: "media_library_not_ready", ErrorMessage: "等待目标媒体库准备好，已保留追更进度"}
		}
		episodes := candidateMissingEpisodes(candidate, missing)
		if len(episodes) == 0 {
			w.record(candidateCtx, "follow.coverage_changed", "selection", "skipped", "该资源已不覆盖本轮剩余缺集，未提交下载", nil)
			continue
		}
		// A completed preparation keeps its authority only for the real source
		// lifetime. Rechecks get a separate finite context, never the spent read
		// window; SiteService still rechecks expiry, actor and exact selection.
		recheckCtx, stopRecheck := context.WithTimeout(ctx, followCandidateRecheckTimeout)
		if candidate.Item.ContentInspection && len(episodes) != len(candidate.Episodes) {
			w.sites.discardContentPreparation(actor, prepared.ContentSelectionToken)
			refined, refineErr := w.sites.prepareFollowContent(recheckCtx, actor, candidate.Item.Token, candidate.Season, episodes, effectiveSubtitlePolicy(snapshot.Filters.Subtitles))
			if refineErr != nil {
				stopRecheck()
				if ErrorCode(refineErr) == codeContentNoMissingFiles {
					filterSummary["no_missing_coverage"]++
					continue
				}
				if rejectedFollowContent(refineErr) {
					filterSummary["content_rejected"]++
					continue
				}
				countFollowContentFailure(filterSummary, refineErr)
				lastSubmitMessage = safeErrorMessage(refineErr, "本次剩余缺集文件核验失败")
				observeFollowRetry(&preparationObserved, refineErr, candidate, lastSubmitMessage)
				continue
			}
			prepared.ContentSelectionToken, prepared.UnconfirmedSubtitles = refined.SelectionToken, refined.UnconfirmedSubtitles
			preparationTokens[refined.SelectionToken] = struct{}{}
			episodes = refined.Episodes
			candidate.Fingerprint = followFingerprint(candidate.SiteID, fmt.Sprintf("%s:%d:%v:%s", candidate.Item.ResourceFingerprint, candidate.Season, episodes, refined.Digest), 0, nil)
		}
		libraryID := snapshot.MediaLibraryID
		// Search may outlive an authorization edit. Each new resource submission
		// uses the owner's current authority; accepted tasks retain their plan.
		actor, err = w.follows.authorization.Resolve(run.OwnerID)
		if err != nil {
			stopRecheck()
			return w.block(run, subscription, CodePermissionDenied, "订阅用户或权限不可用")
		}
		recommendation, routeErr := w.sites.RecommendSiteRoute(recheckCtx, actor, SourceRouteRecommendationInput{ResultToken: candidate.Item.Token, MediaLibraryID: &libraryID, ContentSelectionToken: prepared.ContentSelectionToken})
		recommendation = followSeedRoute(recommendation, candidate.Item, snapshot)
		stopRecheck()
		if routeErr != nil || recommendation.Recommended == nil {
			submitFailures++
			filterSummary["submit_failed"]++
			lastSubmitMessage = "没有可用的下载器与目标媒体库路线"
			if routeErr != nil {
				lastSubmitMessage = safeErrorMessage(routeErr, lastSubmitMessage)
			}
			observeFollowRetry(&retryObserved, routeErr, candidate, lastSubmitMessage)
			w.record(candidateCtx, "follow.route_unavailable", "route", "failed", "资源未提交：没有可用的下载器与目标媒体库路线", map[string]any{"error_code": ErrorCode(routeErr)})
			continue
		}
		if prepared.UnconfirmedSubtitles > 0 {
			filterSummary["subtitle_unconfirmed"] += prepared.UnconfirmedSubtitles
			w.record(candidateCtx, "follow.subtitle_unconfirmed", "selection", "confirmed", "已按字幕偏好筛选；部分视频没有已确认的对应字幕，按当前优先策略继续下载", map[string]any{"unconfirmed_count": prepared.UnconfirmedSubtitles})
		}
		claimed, recovering, err := w.reserveEpisodes(run, subscription.ID, candidate, episodes)
		if errors.Is(err, errFollowImportCancelled) {
			filterSummary["cancelled_import"]++
			w.record(candidateCtx, "follow.reservation", "reserve", "skipped", "已取消过这份资源的入库，继续查找其他资源", map[string]any{"reason": "cancelled_import", "episode_count": len(episodes)})
			continue
		}
		if err != nil || !claimed {
			reason, outcome, message := "active_claim", "skipped", "所选季集已有任务占用，未重复提交该资源"
			if err != nil {
				reason, outcome, message = "reservation_failed", "failed", "无法保留本轮季集占用，未提交该资源"
				stats.mu.Lock()
				stats.reservationFailures++
				stats.mu.Unlock()
			}
			w.record(candidateCtx, "follow.reservation", "reserve", outcome, message, map[string]any{"reason": reason, "episode_count": len(episodes)})
			continue
		}
		season := candidate.Season
		var singleEpisode *int
		if len(episodes) == 1 {
			value := episodes[0]
			singleEpisode = &value
		}
		downloaders := []string{recommendation.Recommended.DownloaderID}
		if recommendation.SourceKind == RouteSourceBT {
			for _, choice := range recommendation.Choices {
				if choice.Enabled && choice.MediaLibraryID == libraryID && choice.DownloaderID != downloaders[0] {
					downloaders = append(downloaders, choice.DownloaderID)
				}
			}
		}
		var download DownloadTaskSummary
		handoffStarted := false
		for index, downloaderID := range downloaders {
			downloaderName, libraryName, routeLabel := "所选下载器", "所选媒体库", "已校验路线"
			for _, choice := range recommendation.Choices {
				if choice.DownloaderID == downloaderID && choice.MediaLibraryID == libraryID {
					downloaderName, libraryName, routeLabel = choice.DownloaderName, choice.LibraryName, choice.RouteLabel
					break
				}
			}
			submitCtx := serverlog.WithBusinessFields(candidateCtx, map[string]any{"downloader_id": downloaderID, "downloader_name": downloaderName, "library_name": libraryName})
			w.record(submitCtx, "follow.route", "route", "planned", fmt.Sprintf("选择资源 %s，下载器：%s，目标媒体库：%s；%s，覆盖本轮 %d 集", serverlog.BusinessDisplayName(candidate.Item.Title), serverlog.BusinessDisplayName(downloaderName), serverlog.BusinessDisplayName(libraryName), serverlog.BusinessDisplayName(routeLabel), len(episodes)), map[string]any{"episode_count": len(episodes)})
			download, err = w.sites.Download(submitCtx, actor, SiteDownloadInput{ContentSelectionToken: prepared.ContentSelectionToken, PreviewToken: prepared.PreviewToken, SelectedEntryTokens: prepared.SelectedEntryTokens, ResultToken: candidate.Item.Token, DownloaderID: downloaderID, MediaLibraryID: &libraryID, Priority: snapshot.DownloadPriority, FollowSubscriptionID: subscription.ID, FollowResourceFingerprint: candidate.Fingerprint, Season: &season, Episode: singleEpisode, BeforeSubmit: func() error {
				current, currentErr := w.currentSubscription(subscription.ID)
				if currentErr != nil || !followRunExecutable(current, run.LifecycleRevision) {
					return appError(CodeConflict, "订阅已暂停或删除", currentErr)
				}
				handoffStarted = true
				return nil
			}, BeforePersist: func(tx *gorm.DB) error {
				current, currentErr := w.follows.LockCurrentSubscription(tx, subscription.ID)
				if currentErr != nil || !followRunExecutable(current, run.LifecycleRevision) {
					return appError(CodeConflict, "订阅已暂停或删除", currentErr)
				}
				return nil
			}}, RequestContext{})
			if err == nil || index+1 == len(downloaders) || !isDefinitiveNoTaskRouteError(ErrorCode(err)) {
				break
			}
			w.record(submitCtx, "follow.route_fallback", "submit", "retry", "公开 BT 资源被明确拒绝且未创建任务，按已有规则尝试下一兼容下载器", map[string]any{"error_code": ErrorCode(err)})
		}
		if err != nil {
			// BeforeSubmit runs after read-only source/preview work, immediately
			// before the durable DownloadService handoff. Failure before that
			// boundary proves no task was attempted by this candidate.
			definitive := !recovering && (!handoffStarted || isDefinitiveNoTaskRouteError(ErrorCode(err)))
			if definitive {
				w.releaseEpisodes(subscription.ID, run.ID, candidate.Fingerprint)
			}
			current, currentErr := w.currentSubscription(subscription.ID)
			if currentErr != nil || !followRunExecutable(current, run.LifecycleRevision) {
				return w.stopRun(run, models.FollowRunCancelled, "follow_inactive", "订阅已暂停或删除")
			}
			if ctx.Err() != nil {
				return w.stopRun(run, models.FollowRunCancelled, "follow_cancelled", "追更任务已取消")
			}
			if ErrorCode(err) == CodeOfflineConfirmationRequired {
				filterSummary["offline_history_skipped"]++
				w.record(candidateCtx, "follow.offline_history_skipped", "route", "skipped", "这个离线路线此前在 30 分钟内未完成，继续其他资源或兼容路线", nil)
				continue
			}
			filterSummary["submit_failed"]++
			submitFailures++
			lastSubmitMessage = safeErrorMessage(err, "资源提交失败")
			observeFollowRetry(&retryObserved, err, candidate, lastSubmitMessage)
			w.record(candidateCtx, "follow.submit_failed", "submit", "failed", "资源未能提交；只有明确未创建任务的拒绝才继续选择其他资源，不确定结果保留原资源占用", map[string]any{"error_code": ErrorCode(err)})
			if !definitive {
				break
			}
			continue
		}
		if err := w.attachDownload(subscription.ID, run.ID, candidate.Fingerprint, download.ID); err != nil {
			return followPersistFailure()
		}
		w.follows.publish("follow.download_submitted", run.OwnerID, run.JobID, models.FollowRunSubmitted)
		submitted++
		for _, episode := range episodes {
			delete(missing, [2]int{candidate.Season, episode})
		}
		w.record(candidateCtx, "follow.submitted", "submit", "accepted", "下载请求已接受，后续下载与入库请查看关联任务；本轮未提前确认入库完成", map[string]any{"related_task_id": download.ID, "related_job_id": download.JobID, "action": download.submissionOutcome})
	}
	filterSummary["candidate_checks_started"] = attempted
	filterSummary["candidate_checks_deferred"] = deferredChecks + len(pool)
	relevantMessage, relevantFailures := applyFollowRetryObservations(&run, retryObserved, missing)
	// Candidate failures remain in process logs/counters. Once their coordinates
	// have accepted tasks, they no longer describe a terminal submission failure.
	// This does not claim that accepted downloads have completed media import.
	if len(missing) == 0 || relevantFailures == 0 {
		submitFailures, lastSubmitMessage = 0, ""
	} else {
		lastSubmitMessage = relevantMessage
	}
	preparationRun := run
	preparationMessage, preparationFailures := applyFollowRetryObservations(&preparationRun, preparationObserved, missing)
	if preparationRun.RetryNotBefore != nil && (run.RetryNotBefore == nil || preparationRun.RetryNotBefore.After(*run.RetryNotBefore)) {
		run.RetryNotBefore, run.RetryCode = preparationRun.RetryNotBefore, preparationRun.RetryCode
	}
	if submitFailures == 0 && len(missing) > 0 {
		status := models.FollowRunFailed
		if submitted > 0 {
			status = models.FollowRunSubmitted
		}
		if candidateBudgetReached {
			message := followCandidateBudgetMessage(submitted, filterSummary)
			return w.finish(run, subscription, status, models.FollowStatusActive, "follow_candidate_budget", message, snapshot, queryNames, len(candidates), filterSummary, submitted)
		}
		if preparationFailures > 0 {
			return w.finish(run, subscription, status, models.FollowStatusActive, "follow_content_unavailable", preparationMessage, snapshot, queryNames, len(candidates), filterSummary, submitted)
		}
	}
	if submitted == 0 {
		if submitFailures > 0 {
			return w.finish(run, subscription, models.FollowRunFailed, models.FollowStatusActive, "follow_submit_failed", lastSubmitMessage, snapshot, queryNames, len(candidates), filterSummary)
		}
		return w.finish(run, subscription, models.FollowRunNoMatch, models.FollowStatusActive, "", "", snapshot, queryNames, len(candidates), filterSummary)
	}
	if submitFailures > 0 {
		return w.finish(run, subscription, models.FollowRunSubmitted, models.FollowStatusActive, "follow_submit_partial", lastSubmitMessage, snapshot, queryNames, len(candidates), filterSummary, submitted)
	}
	return w.finish(run, subscription, models.FollowRunSubmitted, models.FollowStatusActive, "", "", snapshot, queryNames, len(candidates), filterSummary, submitted)
}

// Keep provider details out of persisted summaries. Unclassified failures
// contribute only to the existing total.
var followContentFailures = []struct{ code, key, description string }{
	{"resource_content_metadata_unavailable", "content_magnet_unavailable", "条磁力链接未取得文件清单"},
	{CodeDownloadSourceInvalid, "content_source_unverified", "个资源未能确认来源或所需文件"},
	{cloud.CodeShareExpired, "content_share_expired", "个分享已失效"},
	{"resource_content_timeout", "content_timeout", "个资源读取文件清单超时"},
}

func countFollowContentFailure(summary map[string]int, err error) {
	summary["content_preparation_failed"]++
	code := ErrorCode(err)
	for _, reason := range followContentFailures {
		if code == reason.code {
			summary[reason.key]++
			return
		}
	}
}

func followCandidateBudgetMessage(submitted int, summary map[string]int) string {
	outcome := "本轮未提交下载。"
	if submitted > 0 {
		outcome = fmt.Sprintf("本轮已提交 %d 个下载请求。", submitted)
	}
	var reasons []string
	add := func(count int, description string) {
		if count > 0 {
			reasons = append(reasons, fmt.Sprintf("%d %s", count, description))
		}
	}
	other := summary["content_preparation_failed"]
	for _, reason := range followContentFailures {
		add(summary[reason.key], reason.description)
		other -= summary[reason.key]
	}
	add(other, "个资源未能核实文件内容")
	add(summary["no_missing_coverage"], "个资源不符合本次缺集要求")
	add(summary["content_rejected"], "个资源的文件信息未通过校验")
	add(summary["cancelled_import"], "个资源曾取消入库，已跳过")
	add(summary["offline_history_skipped"], "个资源曾离线下载超时，已跳过")
	if len(reasons) > 0 {
		outcome += strings.Join(reasons, "，") + "。"
	}
	limit := "本轮核验时间已用完"
	if summary["candidate_count_limit"] > 0 {
		limit = "本轮已达到核验数量上限"
	}
	return outcome + fmt.Sprintf("%s，还有 %d 个候选待下次追更检查。", limit, summary["candidate_checks_deferred"])
}

func isDefinitiveNoTaskRouteError(code string) bool {
	switch code {
	case CodeOfflineConfirmationRequired, CodeDownloaderUnavailable, CodeDownloaderStorageUnavailable, CodeDownloadSourceInvalid, CodeDownloadStagingRequired, CodeDownloadStagingUnavailable, CodeMediaLibraryStorageUnavailable, CodeMediaLibraryProfileUnavailable, CodeMediaLibraryPathInvalid, CodeTransferRouteUnsupported:
		return true
	default:
		return false
	}
}

func (w *FollowSearchWorker) searchCandidates(ctx context.Context, actor Actor, subscription models.FollowSubscription, snapshot FollowExecutionSnapshot, missing map[[2]int]struct{}, coverage map[int]MediaCoverageSeason) ([]followCandidate, int, map[string]int) {
	result := []followCandidate{}
	summary := map[string]int{}
	queryNames := 0
	seen := map[string]struct{}{}
	priorities := map[uint]int{}
	for index, id := range snapshot.SiteIDs {
		priorities[id] = index
	}
	orderedSites := append([]uint(nil), snapshot.SiteIDs...)
	if snapshot.Filters.AcquisitionPreference == FollowAcquisitionTransferFirst {
		var records []models.Site
		if err := w.follows.db.WithContext(ctx).Select("id", "kind", "source_type", "plugin_id", "plugin_connection_id").Where("id IN ?", snapshot.SiteIDs).Find(&records).Error; err != nil {
			summary["site_error"]++
			return result, queryNames, summary
		}
		tiers := map[uint]int{}
		for _, record := range records {
			source, _ := routeSourceForSite(record)
			tiers[record.ID] = followAcquisitionTier(snapshot.Filters.AcquisitionPreference, source)
		}
		sort.SliceStable(orderedSites, func(i, j int) bool { return tiers[orderedSites[i]] < tiers[orderedSites[j]] })
	}
	type seedRouteKey struct {
		site    uint
		source  string
		payload string
	}
	seedRoutes := map[seedRouteKey]bool{}
	for _, siteID := range orderedSites {
		sitePriority := priorities[siteID]
		for _, season := range snapshot.Seasons {
			if ctx.Err() != nil {
				summary["search_incomplete"]++
				return result, queryNames, summary
			}
			hasMissing := false
			for key := range missing {
				if key[0] == season {
					hasMissing = true
					break
				}
			}
			if !hasMissing {
				continue
			}
			searchCtx := serverlog.WithBusinessFields(ctx, map[string]any{"site_id": siteID, "season": season})
			filtered := newFollowRejections()
			qualify := func(item SiteSearchResult, report bool) (followCandidate, bool) {
				canTryWithoutSeeders := false
				if followSeederLimited(item, snapshot) {
					key := seedRouteKey{siteID, item.SourceKind, string(item.PayloadKind)}
					var cached bool
					canTryWithoutSeeders, cached = seedRoutes[key]
					if !cached {
						library := snapshot.MediaLibraryID
						route, routeErr := w.sites.RecommendSiteRoute(searchCtx, actor, SourceRouteRecommendationInput{ResultToken: item.Token, MediaLibraryID: &library})
						if routeErr == nil {
							canTryWithoutSeeders = followSeedRoute(route, item, snapshot).Recommended != nil
							seedRoutes[key] = canTryWithoutSeeders
						}
					}
				}
				candidate, reason, ok := buildFollowCandidate(item, siteID, sitePriority, season, snapshot, canTryWithoutSeeders)
				if ok {
					candidate, ok = constrainFollowCandidateCoverage(candidate, coverage[season])
					if !ok {
						reason = "episode_not_confirmed"
					}
				}
				if ok && len(candidateMissingEpisodes(candidate, missing)) == 0 {
					ok, reason = false, "no_missing_coverage"
				}
				if !ok && report {
					summary[reason]++
					filtered.add(reason, item.Title)
					if reason == "seeders" {
						if item.Seeders == nil {
							summary["seeders_unknown"]++
						} else if *item.Seeders == 0 {
							summary["seeders_zero"]++
						}
					}
				}
				if ok && report && canTryWithoutSeeders && followSeederLimited(item, snapshot) {
					if item.Seeders == nil {
						summary["seeders_unknown_offline"]++
					} else if *item.Seeders == 0 {
						summary["seeders_zero_offline"]++
					}
				}
				return candidate, ok
			}
			input := MediaIdentitySearchInput{MediaType: "tv", TMDBID: subscription.TMDBID, Season: &season, Page: 1, SiteID: &siteID, ClientCapabilities: []string{MixedDiscoveryCapability}, Refresh: true}
			input.resultPolicy = inspectionDigest([]any{subscription.ID, subscription.Revision, snapshot, coordinateList(missing)})
			input.preferShares = snapshot.Filters.AcquisitionPreference == FollowAcquisitionTransferFirst
			input.acceptResult = func(item SiteSearchResult) bool {
				if isCloudShareSource(item.SourceKind) {
					summary["share_results"]++
				}
				_, ok := qualify(item, true)
				return ok
			}
			input.preferResult = func(next, previous SiteSearchResult) bool {
				if isCloudShareSource(next.SourceKind) {
					if compared := compareOptionalTime(next.Published, previous.Published); compared != 0 {
						return compared > 0
					}
				}
				left, ok := qualify(next, false)
				if !ok {
					return false
				}
				right, ok := qualify(previous, false)
				left.Fingerprint, right.Fingerprint = "", "" // Same proven resource; compare observations, not their projection hashes.
				return !ok || followCandidateLess(left, right)
			}
			grouped, err := w.sites.SearchMediaIdentity(searchCtx, actor, input)
			filtered.record(searchCtx, w.record)
			if err != nil {
				summary["site_error"]++
				w.record(searchCtx, "follow.search_preflight_failed", "search", "failed", "该站搜索未能完成预检或执行，不把它计为零结果", map[string]any{"error_code": ErrorCode(err)})
				continue
			}
			if queryNames == 0 {
				queryNames = len(grouped.QueryNames)
			}
			for _, group := range grouped.Groups {
				groupCtx := serverlog.WithBusinessFields(searchCtx, map[string]any{"site_name": group.SiteName})
				rejections := newFollowRejections()
				if group.Partial {
					summary["site_incomplete"]++
				}
				if group.ErrorCount > 0 {
					summary["site_error"] += group.ErrorCount
				}
				if group.Status != "success" {
					if group.ErrorCount == 0 {
						summary["site_error"]++
					}
					continue
				}
				for _, item := range group.Items {
					candidate, ok := qualify(item, false)
					if !ok {
						continue
					}
					candidate, ok = constrainFollowCandidateCoverage(candidate, coverage[season])
					if !ok {
						summary["episode_not_confirmed"]++
						rejections.add("episode_not_confirmed", item.Title)
						continue
					}
					if isCloudShareSource(item.SourceKind) || item.ContentInspection {
						// This is a bounded inspection candidate, not title-based coverage.
						// Only actual analyzed leaves may later reserve these missing keys.
						candidate.Episodes = nil
						for key := range missing {
							if key[0] == season {
								candidate.Episodes = append(candidate.Episodes, key[1])
							}
						}
						sort.Ints(candidate.Episodes)
					}
					candidateKey := candidate.Fingerprint
					if isCloudShareSource(item.SourceKind) || item.ContentInspection {
						candidateKey = fmt.Sprintf("%s:%d", candidateKey, season)
					}
					if _, duplicate := seen[candidateKey]; duplicate {
						summary["duplicate"]++
						rejections.add("duplicate", item.Title)
						continue
					}
					covers := false
					for _, episode := range candidate.Episodes {
						if _, ok := missing[[2]int{season, episode}]; ok {
							covers = true
							break
						}
					}
					if !covers {
						summary["no_missing_coverage"]++
						rejections.add("no_missing_coverage", item.Title)
						continue
					}
					seen[candidateKey] = struct{}{}
					if isCloudShareSource(item.SourceKind) {
						summary["share_candidates"]++
					}
					result = append(result, candidate)
				}
				rejections.record(groupCtx, w.record)
			}
		}
	}
	sort.SliceStable(result, func(i, j int) bool { return followCandidateLess(result[i], result[j]) })
	return result, queryNames, summary
}

func buildFollowCandidate(item SiteSearchResult, siteID uint, sitePriority, season int, snapshot FollowExecutionSnapshot, routeWithoutSeeders ...bool) (followCandidate, string, bool) {
	parsed, err := mediarecognition.Parse(mediarecognition.InputFacts{PackageName: item.Title, SourceKind: mediarecognition.SourceDownload, MediaTypeHint: mediarecognition.MediaTypeTV, SeasonHint: &season})
	cloudShare := isCloudShareSource(item.SourceKind) || item.ContentInspection
	if !cloudShare && (err != nil || parsed.Season == nil || *parsed.Season != season || !followEpisodeDeclarationIsUnambiguous(item.Title, season)) {
		return followCandidate{}, "episode_unproven", false
	}
	min, max := parsed.Episodes.EpisodeMin, parsed.Episodes.EpisodeMax
	completeSeason := followCompleteSeasonPattern.MatchString(item.Title)
	if episodeMin, episodeMax, ok := explicitFollowEpisodeRange(item.Title, season); ok {
		min, max = &episodeMin, &episodeMax
	}
	boundsDeclared := min != nil && max != nil
	if cloudShare {
		first, last := 1, 200
		min, max, boundsDeclared, completeSeason = &first, &last, false, false
	}
	if !boundsDeclared && completeSeason {
		episodeMin, episodeMax := 1, 200
		min, max = &episodeMin, &episodeMax
	}
	if min == nil || max == nil || *min < 1 || *max < *min || *max-*min > 200 {
		return followCandidate{}, "episode_unproven", false
	}
	episodes := make([]int, 0, *max-*min+1)
	for value := *min; value <= *max; value++ {
		episodes = append(episodes, value)
	}
	text := strings.ToLower(item.Title + " " + item.Subtitle + " " + strings.Join(item.Tags, " "))
	spec := item.Specifications
	if !containsEvery(text, snapshot.Filters.IncludeKeywords) {
		return followCandidate{}, "include_keyword", false
	}
	if containsAny(text, snapshot.Filters.ExcludeKeywords) {
		return followCandidate{}, "exclude_keyword", false
	}
	if len(snapshot.Filters.Resolutions) > 0 && !matchesAllowed(spec.Resolution, snapshot.Filters.Resolutions) {
		return followCandidate{}, "resolution", false
	}
	if len(snapshot.Filters.VideoCodecs) > 0 && !matchesAllowed(spec.VideoCodec, snapshot.Filters.VideoCodecs) {
		return followCandidate{}, "video_codec", false
	}
	if len(snapshot.Filters.Qualities) > 0 && !matchesAnyAllowed([]string{item.Quality, spec.Source}, snapshot.Filters.Qualities) {
		return followCandidate{}, "quality", false
	}
	if len(snapshot.Filters.ReleaseGroups) > 0 && !matchesAllowed(spec.ReleaseGroup, snapshot.Filters.ReleaseGroups) {
		return followCandidate{}, "release_group", false
	}
	if matchesAllowed(spec.ReleaseGroup, snapshot.Filters.ExcludeReleaseGroups) {
		return followCandidate{}, "excluded_release_group", false
	}
	if followSeederLimited(item, snapshot) && (len(routeWithoutSeeders) == 0 || !routeWithoutSeeders[0]) {
		return followCandidate{}, "seeders", false
	}
	if (snapshot.Filters.MinSizeBytes != nil || snapshot.Filters.MaxSizeBytes != nil) && item.SizeBytes <= 0 {
		return followCandidate{}, "size", false
	}
	if snapshot.Filters.MinSizeBytes != nil && item.SizeBytes < *snapshot.Filters.MinSizeBytes {
		return followCandidate{}, "size", false
	}
	if snapshot.Filters.MaxSizeBytes != nil && item.SizeBytes > *snapshot.Filters.MaxSizeBytes {
		return followCandidate{}, "size", false
	}
	if snapshot.Filters.MaxAgeHours != nil && (item.Published == nil || time.Since(*item.Published) > time.Duration(*snapshot.Filters.MaxAgeHours)*time.Hour) {
		return followCandidate{}, "age", false
	}
	fingerprint := item.ResourceFingerprint
	if fingerprint == "" {
		fingerprint = followFingerprint(siteID, item.Title, item.SizeBytes, item.Published)
	}
	return followCandidate{SiteID: siteID, SitePriority: sitePriority, Item: item, Season: season, Episodes: episodes, CompleteSeason: completeSeason, EpisodeBoundsDeclared: boundsDeclared, Fingerprint: fingerprint, QualityRank: qualityPreferenceRank(item, snapshot), AcquisitionTier: followAcquisitionTier(snapshot.Filters.AcquisitionPreference, item.SourceKind)}, "", true
}

func explicitFollowEpisodeRange(title string, season int) (int, int, bool) {
	match := followEpisodeRangePattern.FindStringSubmatch(title)
	if len(match) != 5 {
		return 0, 0, false
	}
	matchedSeason, seasonErr := strconv.Atoi(match[1])
	first, firstErr := strconv.Atoi(match[2])
	last, lastErr := strconv.Atoi(match[4])
	if match[3] != "" {
		lastSeason, err := strconv.Atoi(match[3])
		if err != nil || lastSeason != season {
			return 0, 0, false
		}
	}
	return first, last, seasonErr == nil && firstErr == nil && lastErr == nil && matchedSeason == season
}

// The general recognizer intentionally projects one episode for some compound
// names. Automation must reject extra declarations it cannot bound instead of
// treating that first episode as the complete contents of a torrent or file.
func followEpisodeDeclarationIsUnambiguous(title string, season int) bool {
	if span := followEpisodeRangePattern.FindStringIndex(title); span != nil {
		if _, _, ok := explicitFollowEpisodeRange(title, season); !ok {
			return false
		}
		if followEpisodeContinuationPattern.MatchString(title[span[1]:]) {
			return false
		}
		return !followEpisodeMarkerPattern.MatchString(title[:span[0]] + " " + title[span[1]:])
	}
	markers := followEpisodeMarkerPattern.FindAllStringIndex(title, -1)
	if len(markers) > 1 {
		return false
	}
	return len(markers) == 0 || !followEpisodeContinuationPattern.MatchString(title[markers[0][1]:])
}

// Torrent submissions cannot select individual files here. A range must not
// smuggle unknown/future episodes alongside a known missing one. Cloud shares
// instead prove and select each actual missing file in prepareFollowShare.
func constrainFollowCandidateCoverage(candidate followCandidate, coverage MediaCoverageSeason) (followCandidate, bool) {
	if isCloudShareSource(candidate.Item.SourceKind) || candidate.Item.ContentInspection {
		return candidate, true
	}
	confirmed := make(map[int]struct{}, len(coverage.Episodes))
	for _, episode := range coverage.Episodes {
		if episode.Status == "present" || episode.Status == "missing" {
			confirmed[episode.EpisodeNumber] = struct{}{}
		}
	}
	// An explicit bound remains evidence even beside a complete-season label;
	// replacing it first would silently erase out-of-snapshot episodes.
	if !candidate.CompleteSeason || candidate.EpisodeBoundsDeclared {
		for _, episode := range candidate.Episodes {
			if _, ok := confirmed[episode]; !ok {
				return followCandidate{}, false
			}
		}
	}
	if candidate.CompleteSeason {
		if coverage.Counts.Unknown > 0 || coverage.Counts.Future > 0 || len(confirmed) == 0 || len(confirmed) != coverage.Counts.Total {
			return followCandidate{}, false
		}
		candidate.Episodes = make([]int, 0, len(confirmed))
		for episode := range confirmed {
			candidate.Episodes = append(candidate.Episodes, episode)
		}
		sort.Ints(candidate.Episodes)
	}
	return candidate, true
}

func selectFollowCandidates(candidates []followCandidate, missing map[[2]int]struct{}, limit int) []followCandidate {
	remaining := map[[2]int]struct{}{}
	for key := range missing {
		remaining[key] = struct{}{}
	}
	pool := append([]followCandidate(nil), candidates...)
	selected := []followCandidate{}
	for len(remaining) > 0 && len(selected) < limit {
		best := -1
		bestCoverage := 0
		bestExcess := 0
		for index, candidate := range pool {
			coverage := 0
			for _, episode := range candidate.Episodes {
				if _, ok := remaining[[2]int{candidate.Season, episode}]; ok {
					coverage++
				}
			}
			excess := len(candidate.Episodes) - coverage
			if coverage > 0 && (best < 0 || candidate.AcquisitionTier < pool[best].AcquisitionTier || candidate.AcquisitionTier == pool[best].AcquisitionTier && (coverage > bestCoverage || coverage == bestCoverage && (excess < bestExcess || excess == bestExcess && followCandidateLess(candidate, pool[best])))) {
				best, bestCoverage, bestExcess = index, coverage, excess
			}
		}
		if best < 0 || bestCoverage == 0 {
			break
		}
		chosen := pool[best]
		selected = append(selected, chosen)
		for _, episode := range chosen.Episodes {
			delete(remaining, [2]int{chosen.Season, episode})
		}
		pool = append(pool[:best], pool[best+1:]...)
	}
	return selected
}

func followCandidateLess(left, right followCandidate) bool {
	if left.AcquisitionTier != right.AcquisitionTier {
		return left.AcquisitionTier < right.AcquisitionTier
	}
	if left.SitePriority != right.SitePriority {
		return left.SitePriority < right.SitePriority
	}
	if left.QualityRank != right.QualityRank {
		return left.QualityRank < right.QualityRank
	}
	if left.SubtitleRank != right.SubtitleRank {
		return left.SubtitleRank < right.SubtitleRank
	}
	ls, rs := -1, -1
	if left.Item.Seeders != nil {
		ls = *left.Item.Seeders
	}
	if right.Item.Seeders != nil {
		rs = *right.Item.Seeders
	}
	if ls != rs {
		return ls > rs
	}
	if compared := compareOptionalTime(left.Item.Published, right.Item.Published); compared != 0 {
		return compared > 0
	}
	return left.Fingerprint < right.Fingerprint
}

func (w *FollowSearchWorker) reserveEpisodes(run models.FollowRun, subscriptionID string, candidate followCandidate, episodes []int) (bool, bool, error) {
	now := w.follows.now()
	reserved := false
	recovering := false
	err := w.follows.db.Transaction(func(tx *gorm.DB) error {
		record, err := w.follows.LockCurrentSubscription(tx, subscriptionID)
		if err != nil {
			return err
		}
		if !followRunExecutable(record, run.LifecycleRevision) {
			return appError(CodeConflict, "订阅已暂停", nil)
		}
		// Reusing a completed download would reattach its cancelled import.
		// Check the original selection even after a later run replaced its claim.
		var cancelled int64
		if err := transferWithDownload(tx).
			Where("download.follow_subscription_id=? AND download.follow_resource_fingerprint=? AND download.phase=? AND jobs.status=?", subscriptionID, candidate.Fingerprint, models.DownloadTaskStatusCompleted, models.JobStatusCancelled).
			Count(&cancelled).Error; err != nil {
			return err
		}
		if cancelled != 0 {
			return errFollowImportCancelled
		}
		existing := make(map[int]models.FollowEpisodeClaim, len(episodes))
		for _, episode := range episodes {
			var claim models.FollowEpisodeClaim
			err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&claim, "subscription_id = ? AND season_number = ? AND episode_number = ?", subscriptionID, candidate.Season, episode).Error
			if err == nil && (claim.DownloadTaskID != nil || claim.State == "queued" && claim.ResourceFingerprint != candidate.Fingerprint) {
				// A queued claim without a task can be an uncertain persistence
				// result. Only its original fingerprint may retry idempotently.
				return nil
			}
			if err != nil && err != gorm.ErrRecordNotFound {
				return err
			}
			if err == nil {
				existing[episode] = claim
				recovering = recovering || claim.State == "queued"
			}
		}
		for _, episode := range episodes {
			_, exists := existing[episode]
			claim := models.FollowEpisodeClaim{SubscriptionID: subscriptionID, SeasonNumber: candidate.Season, EpisodeNumber: episode, State: "queued", RunID: &run.ID, ResourceFingerprint: candidate.Fingerprint, UpdatedAt: now}
			if !exists {
				if err := tx.Create(&claim).Error; err != nil {
					return err
				}
			} else {
				if err := tx.Model(&models.FollowEpisodeClaim{}).Where("subscription_id = ? AND season_number = ? AND episode_number = ?", subscriptionID, candidate.Season, episode).Updates(map[string]any{"state": "queued", "run_id": run.ID, "download_task_id": nil, "resource_fingerprint": candidate.Fingerprint, "updated_at": now}).Error; err != nil {
					return err
				}
			}
			reserved = true
		}
		return nil
	})
	return reserved, recovering, err
}
func (w *FollowSearchWorker) releaseEpisodes(subscriptionID, runID, fingerprint string) {
	_ = w.follows.db.Model(&models.FollowEpisodeClaim{}).Where("subscription_id = ? AND run_id = ? AND resource_fingerprint = ? AND download_task_id IS NULL", subscriptionID, runID, fingerprint).Updates(map[string]any{"state": "failed", "updated_at": w.follows.now()}).Error
}
func (w *FollowSearchWorker) attachDownload(subscriptionID, runID, fingerprint, downloadID string) error {
	return w.follows.db.Model(&models.FollowEpisodeClaim{}).Where("subscription_id = ? AND run_id = ? AND resource_fingerprint = ? AND state='queued' AND download_task_id IS NULL", subscriptionID, runID, fingerprint).Updates(map[string]any{"state": "downloading", "download_task_id": downloadID, "updated_at": w.follows.now()}).Error
}
func (w *FollowSearchWorker) upsertImported(subscriptionID string, season, episode int) error {
	now := w.follows.now()
	return w.follows.db.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "subscription_id"}, {Name: "season_number"}, {Name: "episode_number"}}, DoUpdates: clause.Assignments(map[string]any{"state": "imported", "updated_at": now})}).Create(&models.FollowEpisodeClaim{SubscriptionID: subscriptionID, SeasonNumber: season, EpisodeNumber: episode, State: "imported", UpdatedAt: now}).Error
}

func (w *FollowSearchWorker) excludeClaimedDownloads(ctx context.Context, subscriptionID string, missing map[[2]int]struct{}) (map[[2]int]struct{}, error) {
	if err := releaseCancelledTransferClaims(w.follows.db.WithContext(ctx), subscriptionID, "", w.follows.now()); err != nil {
		return nil, err
	}
	var claims []models.FollowEpisodeClaim
	if err := w.follows.db.Where(`subscription_id = ? AND (download_task_id IS NOT NULL OR state = ? OR EXISTS (
		SELECT 1 FROM download_tasks pending
		WHERE pending.follow_subscription_id=follow_episode_claims.subscription_id
		AND pending.follow_resource_fingerprint=follow_episode_claims.resource_fingerprint
		AND pending.scrape_status IN ('completed_unverified','completed_unrecognized','completed_verified')
		AND (pending.provider_task_id<>'' OR pending.completed_manifest_json NOT IN ('','{}'))
		AND pending.target_library_id IS NOT NULL AND pending.phase NOT IN (?,?)
	))`, subscriptionID, "queued", models.DownloadTaskStatusCompleted, models.DownloadTaskStatusCancelled).Find(&claims).Error; err != nil {
		return nil, err
	}
	for _, claim := range claims {
		var task models.DownloadTask
		query := w.follows.db.Where("id = ?", claim.DownloadTaskID)
		if claim.DownloadTaskID == nil {
			// Recover the commit-before-claim-attachment window from the durable
			// task identity, without fetching a new source or changing its route.
			query = w.follows.db.Where("follow_subscription_id = ? AND follow_resource_fingerprint = ?", subscriptionID, claim.ResourceFingerprint)
		}
		if err := query.First(&task).Error; err != nil {
			if err != gorm.ErrRecordNotFound {
				return nil, err
			}
			continue
		}
		if task.LastErrorCode == downloadCancellationPending || downloadCompletionPending(task) || task.Phase != models.DownloadTaskStatusFailed && task.Phase != models.DownloadTaskStatusCancelled {
			if claim.DownloadTaskID == nil {
				restored := false
				err := w.follows.db.Transaction(func(tx *gorm.DB) error {
					var current models.DownloadTask
					err := tx.Where("id = ? AND job_id = ? AND owner_id = ? AND follow_subscription_id = ? AND follow_resource_fingerprint = ?", task.ID, task.JobID, task.OwnerID, subscriptionID, claim.ResourceFingerprint).First(&current).Error
					if errors.Is(err, gorm.ErrRecordNotFound) {
						return nil
					}
					if err != nil {
						return err
					}
					if current.LastErrorCode != downloadCancellationPending && !downloadCompletionPending(current) && (current.Phase == models.DownloadTaskStatusFailed || current.Phase == models.DownloadTaskStatusCancelled) {
						return nil
					}
					updated := tx.Model(&claim).Where("download_task_id IS NULL").
						Where(map[string]any{"resource_fingerprint": claim.ResourceFingerprint, "state": claim.State, "run_id": claim.RunID, "updated_at": claim.UpdatedAt}).
						Updates(map[string]any{"state": "downloading", "download_task_id": current.ID, "updated_at": w.follows.now()})
					if updated.Error != nil {
						return updated.Error
					}
					restored = updated.RowsAffected == 1
					task = current
					return nil
				})
				if err != nil {
					return nil, err
				}
				if !restored {
					continue
				}
			}
			if _, needed := missing[[2]int{claim.SeasonNumber, claim.EpisodeNumber}]; needed {
				fields := map[string]any{"related_task_id": task.ID, "related_job_id": task.JobID, "season": claim.SeasonNumber}
				if task.DownloaderID != nil {
					fields["downloader_id"] = *task.DownloaderID
				}
				w.record(ctx, "follow.active_claim", "coverage", "skipped", fmt.Sprintf("S%02dE%02d 已由原下载任务占用，本轮不重复下载", claim.SeasonNumber, claim.EpisodeNumber), fields)
			}
			delete(missing, [2]int{claim.SeasonNumber, claim.EpisodeNumber})
		} else {
			if err := w.follows.db.Model(&claim).Updates(map[string]any{"state": "failed", "download_task_id": nil, "updated_at": w.follows.now()}).Error; err != nil {
				return nil, err
			}
		}
	}
	return missing, nil
}

func (w *FollowSearchWorker) currentSubscription(id string) (models.FollowSubscription, error) {
	var record models.FollowSubscription
	err := w.follows.db.First(&record, "id = ?", id).Error
	return record, err
}
func (w *FollowSearchWorker) block(run models.FollowRun, subscription models.FollowSubscription, code, message string) WorkerResult {
	return w.finish(run, subscription, models.FollowRunFailed, models.FollowStatusBlocked, code, message, FollowExecutionSnapshot{}, 0, 0, map[string]int{})
}

func (w *FollowSearchWorker) waitForCoverage(run models.FollowRun, subscription models.FollowSubscription, snapshot FollowExecutionSnapshot, message string, unknown int, reasons ...mediaCoverageUncertainty) WorkerResult {
	// Uncertain metadata/absence is temporary. Keep the normal schedule active
	// without claiming a successful search or marking the subscription complete.
	summary := map[string]int{}
	if unknown > 0 {
		summary["coverage_unknown"] = unknown
	}
	for _, reason := range reasons {
		addFollowCoverageReasons(summary, reason)
	}
	return w.finish(run, subscription, models.FollowRunFailed, models.FollowStatusActive, "follow_coverage_unknown", message, snapshot, 0, 0, summary)
}

func addFollowCoverageReasons(summary map[string]int, uncertain mediaCoverageUncertainty) {
	for reason, count := range map[string]int{"coverage_library_unknown": uncertain.Library, "coverage_air_date_unknown": uncertain.AirDate, "coverage_metadata_unknown": uncertain.Metadata, "coverage_seasons_unavailable": uncertain.Seasons} {
		if count > 0 {
			summary[reason] = count
		}
	}
}

func followCoverageWaitMessage(uncertain mediaCoverageUncertainty) string {
	parts := []string{}
	if uncertain.Library > 0 {
		parts = append(parts, fmt.Sprintf("媒体库扫描尚不完整或当前目录依据待核实，%d 集已播剧集无法确认是否缺失；请在媒体库页面查看覆盖与识别任务，必要时执行完整核对", uncertain.Library))
	}
	if uncertain.AirDate > 0 {
		parts = append(parts, fmt.Sprintf("%d 集播出信息不完整，等待剧集播出日期更新", uncertain.AirDate))
	}
	if uncertain.Metadata > 0 {
		parts = append(parts, fmt.Sprintf("%d 集的 TMDB 剧集信息暂缺，等待元数据更新", uncertain.Metadata))
	}
	if uncertain.Seasons > 0 {
		parts = append(parts, fmt.Sprintf("%d 个季的 TMDB 剧集清单暂不可用，等待季信息恢复", uncertain.Seasons))
	}
	if len(parts) == 0 {
		parts = append(parts, "所选季剧集信息暂不完整，等待信息更新")
	}
	return strings.Join(parts, "；") + "；当前没有可独立搜索的明确缺集，将按计划重新检查"
}
func (w *FollowSearchWorker) stopRun(run models.FollowRun, status, code, message string) WorkerResult {
	now := w.follows.now()
	if err := w.follows.db.Model(&run).Updates(map[string]any{"status": status, "error_code": code, "error_message": message, "finished_at": now, "updated_at": now}).Error; err != nil {
		return followPersistFailure()
	}
	w.follows.publish("follow.cancelled", run.OwnerID, run.JobID, status)
	return WorkerResult{}
}
func (w *FollowSearchWorker) finish(run models.FollowRun, subscription models.FollowSubscription, runStatus, subscriptionStatus, code, message string, snapshot FollowExecutionSnapshot, queryNames, candidates int, summary map[string]int, selected ...int) WorkerResult {
	now := w.follows.now()
	next := now.Add(time.Duration(snapshot.Schedule.Minutes) * time.Minute)
	if snapshot.Schedule.Minutes == 0 {
		var stored FollowExecutionSnapshot
		if json.Unmarshal([]byte(run.ExecutionSnapshotJSON), &stored) == nil {
			next = now.Add(time.Duration(stored.Schedule.Minutes) * time.Minute)
		}
	}
	var nextRun *time.Time
	if subscriptionStatus != models.FollowStatusCompleted {
		nextRun = &next
	}
	summaryRaw, _ := json.Marshal(summary)
	selectedCount := 0
	if len(selected) > 0 {
		selectedCount = selected[0]
	}
	err := w.follows.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&models.FollowRun{}).Where("id = ?", run.ID).Updates(map[string]any{"status": runStatus, "searched_names_count": queryNames, "candidates": candidates, "selected": selectedCount, "filter_summary_json": string(summaryRaw), "error_code": code, "error_message": message, "retry_not_before": run.RetryNotBefore, "retry_code": run.RetryCode, "finished_at": now, "updated_at": now}).Error; err != nil {
			return err
		}
		if err := tx.Model(&models.FollowSubscription{}).Where("id = ?", subscription.ID).Updates(map[string]any{"last_run_id": run.ID, "last_run_at": now, "updated_at": now}).Error; err != nil {
			return err
		}
		updated := tx.Model(&models.FollowSubscription{}).
			Where("id = ? AND revision = ? AND lifecycle_revision = ? AND status <> ?", subscription.ID, run.SubscriptionRevision, run.LifecycleRevision, models.FollowStatusPaused).
			Updates(map[string]any{"status": subscriptionStatus, "next_run_at": nextRun, "last_error_code": code, "last_error_message": message, "updated_at": now})
		if updated.Error != nil {
			return updated.Error
		}
		reopened := subscription.Status == models.FollowStatusCompleted && subscription.NextRunAt == nil && subscriptionStatus == models.FollowStatusActive
		if updated.RowsAffected == 1 && (subscriptionStatus == models.FollowStatusCompleted || reopened) {
			return tx.Model(&models.ScheduleDefinition{}).
				Where("managed_key = ?", managedScheduleKey("follow_search", "follow", subscription.ID)).
				Updates(map[string]any{"enabled": reopened, "next_run_at": nextRun, "revision": gorm.Expr("revision + 1"), "updated_at": now}).Error
		}
		return nil
	})
	if err != nil {
		return followPersistFailure()
	}
	eventType := map[string]string{models.FollowRunNoMatch: "follow.no_match", models.FollowRunCompleted: "follow.completed", models.FollowRunFailed: "follow.blocked"}[runStatus]
	if runStatus == models.FollowRunFailed && subscriptionStatus == models.FollowStatusActive {
		eventType = "follow.submit_failed"
		if code == "follow_search_incomplete" {
			eventType = "follow.search_failed"
		} else if code == "follow_coverage_unknown" {
			eventType = "follow.coverage_waiting"
		} else if code == "follow_candidate_budget" || code == "follow_content_unavailable" {
			eventType = "follow.content_waiting"
		}
	}
	if eventType != "" {
		w.follows.publish(eventType, run.OwnerID, run.JobID, runStatus)
	}
	return WorkerResult{}
}

func coordinateList(missing map[[2]int]struct{}) []FollowEpisodeCoordinate {
	result := make([]FollowEpisodeCoordinate, 0, len(missing))
	for key := range missing {
		result = append(result, FollowEpisodeCoordinate{Season: key[0], Episode: key[1]})
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Season != result[j].Season {
			return result[i].Season < result[j].Season
		}
		return result[i].Episode < result[j].Episode
	})
	return result
}
func countEpisodeStatus(items []MediaCoverageEpisode, status string) int {
	count := 0
	for _, item := range items {
		if item.Status == status {
			count++
		}
	}
	return count
}
func containsEvery(text string, values []string) bool {
	for _, value := range values {
		if !strings.Contains(text, strings.ToLower(value)) {
			return false
		}
	}
	return true
}
func containsAny(text string, values []string) bool {
	for _, value := range values {
		if strings.Contains(text, strings.ToLower(value)) {
			return true
		}
	}
	return false
}
func matchesAllowed(value string, allowed []string) bool {
	if len(allowed) == 0 {
		return false
	}
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return false
	}
	for _, item := range allowed {
		normalized := strings.ToLower(strings.TrimSpace(item))
		if normalized == "" {
			continue
		}
		if value == normalized || strings.Contains(value, normalized) || strings.Contains(normalized, value) {
			return true
		}
	}
	return false
}
func matchesAnyAllowed(values, allowed []string) bool {
	for _, value := range values {
		if matchesAllowed(value, allowed) {
			return true
		}
	}
	return false
}
func qualityPreferenceRank(item SiteSearchResult, snapshot FollowExecutionSnapshot) int {
	preference := func(values []string, actual ...string) int {
		if len(values) == 0 {
			return 0
		}
		for index, value := range values {
			if matchesAnyAllowed(actual, []string{value}) {
				return index
			}
		}
		return len(values)
	}
	resolution := preference(snapshot.Filters.Resolutions, item.Specifications.Resolution)
	codec := preference(snapshot.Filters.VideoCodecs, item.Specifications.VideoCodec)
	quality := preference(snapshot.Filters.Qualities, item.Quality, item.Specifications.Source)
	return resolution*1024 + codec*32 + quality
}
func followFingerprint(siteID uint, title string, size int64, published *time.Time) string {
	stamp := ""
	if published != nil {
		stamp = published.UTC().Format(time.RFC3339Nano)
	}
	sum := sha256.Sum256([]byte(strconv.FormatUint(uint64(siteID), 10) + "\x00" + strings.ToLower(strings.Join(strings.Fields(title), " ")) + "\x00" + strconv.FormatInt(size, 10) + "\x00" + stamp))
	return hex.EncodeToString(sum[:])
}
func candidateMissingEpisodes(candidate followCandidate, missing map[[2]int]struct{}) []int {
	result := []int{}
	for _, episode := range candidate.Episodes {
		if _, ok := missing[[2]int{candidate.Season, episode}]; ok {
			result = append(result, episode)
		}
	}
	return result
}
func candidateFingerprints(candidates []followCandidate) []string {
	result := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		result = append(result, candidate.Fingerprint)
	}
	return result
}

func followRunExecutable(subscription models.FollowSubscription, lifecycleRevision uint64) bool {
	return subscription.Status != models.FollowStatusPaused && subscription.LifecycleRevision == lifecycleRevision
}

func followPersistFailure() WorkerResult {
	return WorkerResult{ErrorCode: "follow_state_persist_failed", ErrorMessage: "追更状态保存失败"}
}
