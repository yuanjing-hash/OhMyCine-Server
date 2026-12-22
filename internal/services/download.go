package services

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/cloud"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/cloud/quark"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/authz"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/classification"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/credential"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/database"
	serverlog "github.com/yuanjing-hash/OhMyCine-Server/internal/logging"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/medialibrary"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/mediarecognition"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	downloadpkg "github.com/yuanjing-hash/OhMyCine-Server/pkg/downloader"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/metadata/tmdb"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/nodeprotocol"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/resourcecontent"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	maxCompletedManifestBytes          = 1 << 20
	maxCompletedManifestFiles          = 5000
	pan115DownloadFallbackPollInterval = 20 * time.Second
	pan115DownloadHeartbeatInterval    = 10 * time.Second
	lateSubmissionCancelTimeout        = 15 * time.Second
	managedTagCleanupRetryInterval     = time.Minute
)

var errDownloadProviderIdentityChanged = errors.New("download provider identity changed during cleanup")
var errManagedTagCleanupUnsupported = errors.New("downloader managed tag cleanup is unsupported")

type providerEventWakeState struct {
	generation uint64
	wake       chan struct{}
}

type providerEventWakeHub struct {
	mu     sync.Mutex
	states map[uint]*providerEventWakeState
}

func newProviderEventWakeHub() *providerEventWakeHub {
	return &providerEventWakeHub{states: map[uint]*providerEventWakeState{}}
}

func (h *providerEventWakeHub) snapshot(connectionID uint) (uint64, <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.states[connectionID]
	if state == nil {
		state = &providerEventWakeState{wake: make(chan struct{})}
		h.states[connectionID] = state
	}
	return state.generation, state.wake
}

func (h *providerEventWakeHub) publish(connectionID uint) {
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.states[connectionID]
	if state == nil {
		state = &providerEventWakeState{wake: make(chan struct{})}
		h.states[connectionID] = state
	}
	state.generation++
	close(state.wake)
	state.wake = make(chan struct{})
}

type DownloadService struct {
	db              *gorm.DB
	audit           *AuditService
	credentials     *credential.Store
	downloader      *DownloaderService
	settings        *DownloadSettingsService
	queue           *QueueService
	log             zerolog.Logger
	metadata        *MetadataSettingsService
	aiRecognition   *AIRecognitionSettingsService
	transfers       *TransferService
	seeding         *SeedingSettingsService
	providerEvents  *providerEventWakeHub
	pluginDownloads *PluginDownloadExecutor
}

func (s *DownloadService) SetPluginDownloadExecutor(executor *PluginDownloadExecutor) {
	s.pluginDownloads = executor
}

func (s *DownloadService) SubmitPluginDownload(ctx context.Context, actor Actor, input SubmitPluginDownloadInput, request RequestContext) (DownloadTaskSummary, error) {
	if s.pluginDownloads == nil {
		return DownloadTaskSummary{}, appError(CodePluginRuntimeUnavailable, "插件下载服务不可用", nil)
	}
	return s.pluginDownloads.Submit(ctx, actor, input, request)
}

func NewDownloadService(db *gorm.DB, audit *AuditService, credentials *credential.Store, downloader *DownloaderService, settings *DownloadSettingsService, queue *QueueService, log zerolog.Logger) *DownloadService {
	service := &DownloadService{db: db, audit: audit, credentials: credentials, downloader: downloader, settings: settings, queue: queue, log: log, providerEvents: newProviderEventWakeHub()}
	queue.SetInterruptAcknowledged(service.finalizeInterrupt)
	queue.SetRetryAccepted(service.acceptRetry)
	queue.SetRetryReplacement(service.replaceRejectedOfflineRetry)
	return service
}

// acceptRetry keeps the generic Job and its download-domain fact coherent in
// the same transaction. The failed phase is deliberately retained until the
// worker reconciles the provider: pan115 may need it to decide whether a
// provider-side failed task must be replaced, while qBittorrent can resume an
// existing active task without another submission.
func (s *DownloadService) acceptRetry(tx *gorm.DB, job models.Job, now time.Time) error {
	if job.JobType != "download" {
		return nil
	}
	var original models.DownloadTask
	if err := tx.First(&original, "job_id = ?", job.ID).Error; err != nil {
		return err
	}
	if original.LastErrorCode == CodeOfflineDeadlineExceeded {
		return appError(CodeQueueStateConflict, "原离线任务已超时，请通过重新选择资源确认本次下载", nil)
	}
	if original.OfflineSettledAt != nil && original.OfflineReadyAt == nil {
		return appError(CodeQueueStateConflict, "原云端获取已结束，请重新选择资源后提交", nil)
	}
	result := tx.Model(&models.DownloadTask{}).Where("job_id = ?", job.ID).Updates(map[string]any{
		"last_error_code":    "",
		"last_error_message": "",
		"finished_at":        nil,
		"history_cleared_at": nil,
		"updated_at":         now,
	})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return appError("download_state_persist_failed", "下载任务重试状态保存失败", nil)
	}
	return nil
}

func (s *DownloadService) SetMetadataSettings(settings *MetadataSettingsService) {
	s.metadata = settings
}

func (s *DownloadService) SetAIRecognitionSettings(settings *AIRecognitionSettingsService) {
	s.aiRecognition = settings
}

func (s *DownloadService) SetTransferService(transfers *TransferService) {
	s.transfers = transfers
	if transfers != nil {
		transfers.SetCompletedManifestVerifier(func(ctx context.Context, task *models.DownloadTask, manifest downloadpkg.Manifest) (downloadpkg.Manifest, error) {
			return NewDownloadWorker(s).verifyCompleted(ctx, task, manifest)
		})
	}
}

func (s *DownloadService) SetSeedingSettings(settings *SeedingSettingsService) {
	s.seeding = settings
}

// ProviderEventsChanged wakes every active 115 offline worker using this
// connection. The provider task API remains authoritative; life events are a
// low-latency signal and bounded polling still covers delayed or missed events.
func (s *DownloadService) ProviderEventsChanged(_ context.Context, connectionID uint, events []models.ProviderEvent) error {
	if connectionID != 0 && len(events) > 0 && s.providerEvents != nil {
		s.providerEvents.publish(connectionID)
		if s.db == nil || s.queue == nil {
			return nil
		}
		now := s.queue.clock.Now()
		var ids []string
		if err := s.db.Table("download_tasks AS t").Select("t.job_id").Joins("JOIN storages AS st ON st.id = t.staging_storage_id").Joins("JOIN jobs AS j ON j.id = t.job_id").Where("st.connection_id = ? AND t.provider_task_id <> '' AND t.phase NOT IN (?,?) AND j.status = ? AND j.last_error_code = ''", connectionID, models.DownloadTaskStatusCancelled, models.DownloadTaskStatusCompleted, models.JobStatusRetryWait).Order("j.next_attempt_at,t.id").Limit(500).Pluck("t.job_id", &ids).Error; err != nil {
			return err
		}
		if len(ids) > 0 {
			if err := s.db.Model(&models.Job{}).Where("id IN ? AND status = ? AND last_error_code = ''", ids, models.JobStatusRetryWait).Updates(map[string]any{"status": models.JobStatusQueued, "next_attempt_at": nil, "updated_at": now, "revision": gorm.Expr("revision+1")}).Error; err != nil {
				return err
			}
			s.queue.wake()
		}
	}
	return nil
}

type DownloadSourceInput struct {
	// Derived only from verified complete content facts at an internal handoff.
	// This goal is observation authority; it never changes ContentSelection.
	offlineRequired *downloadpkg.OfflineRequiredPlan
	// Admission-only authority minted by verified content selection. It cannot
	// be deserialized from HTTP or reconstructed from a stored source string.
	selectionOrigin  *selectedSourceOrigin
	AllFilesVerified bool                       `json:"-"`
	ContentSelection *resourcecontent.Selection `json:"-"`
	ShareSelection   *cloud.ShareSelection
	Kind             string
	URL              string
	Torrent          []byte
	Filename         string
}

type SubmitDownloadInput struct {
	// Only a successful read made by this request may be reused by selected
	// share children. Public handlers never deserialize inspection evidence.
	shareValidation             *siteShareValidationEntry
	offlineIntakeDigest         string
	OfflineFailureOverrideToken string
	// Internal replacement acquisition: never recycle a conflicting old version.
	PreserveExistingVersions bool
	// SourceSiteID is set only by SiteService after validating its actor-bound claim.
	// Public download handlers never deserialize provenance from the client.
	SourceSiteID          uint
	DownloaderID          string
	MediaLibraryID        *uint
	ProfileID             uint
	DisplayName           string
	Priority              int
	Source                DownloadSourceInput
	PluginID              string
	PluginVersion         string
	PluginConnectionID    string
	PluginResourceClaimID string
	// RecognitionOverride is an internal-only, already GetByID-verified media
	// identity. Public download handlers never deserialize this field.
	RecognitionOverride       *DownloadRecognitionIdentity
	FollowSubscriptionID      string
	FollowResourceFingerprint string
	ForceRecognitionOverride  bool
	// BeforePersist is an internal transactional guard used by automation
	// orchestrators. It runs after the download Job has acquired SQLite's write
	// transaction and immediately before the DownloadTask is inserted.
	BeforePersist func(*gorm.DB) error
	// AfterPersist binds an internal observation claim in the same transaction.
	// It may only write database records and is never part of public input.
	AfterPersist func(*gorm.DB, models.DownloadTask) error
}

const maxBatchDownloadSources = 50

type SubmitDownloadBatchInput struct {
	OfflineFailureOverrides []OfflineFailureOverride
	DownloaderID            string
	MediaLibraryID          *uint
	ProfileID               uint
	DisplayName             string
	Priority                int
	SourceKind              string
	Sources                 []string
}

type SubmitDownloadBatchItem struct {
	OfflineFailureWarning *OfflineFailureWarning `json:"offline_failure_warning,omitempty"`
	Index                 int                    `json:"index"`
	Task                  *DownloadTaskSummary   `json:"task,omitempty"`
	ErrorCode             string                 `json:"error_code,omitempty"`
	Message               string                 `json:"message,omitempty"`
}

type SubmitDownloadBatchResult struct {
	Submitted int                       `json:"submitted"`
	Failed    int                       `json:"failed"`
	Results   []SubmitDownloadBatchItem `json:"results"`
}

// SubmitBatch deliberately reuses Submit for every source so downloader,
// route, permission, audit and queue invariants stay identical to a single
// download. Partial success is explicit and indexed; source URLs are never
// echoed back because they may contain private tracker or share material.
func (s *DownloadService) SubmitBatch(ctx context.Context, actor Actor, input SubmitDownloadBatchInput, request RequestContext) (SubmitDownloadBatchResult, error) {
	if input.SourceKind != downloadpkg.SourceURL && !isCloudShareSource(input.SourceKind) {
		return SubmitDownloadBatchResult{}, appError(CodeDownloadSourceInvalid, "批量下载仅支持链接或 115 分享来源", nil)
	}
	if len(input.Sources) == 0 || len(input.Sources) > maxBatchDownloadSources {
		return SubmitDownloadBatchResult{}, appError(CodeDownloadSourceInvalid, "一次可提交 1 到 50 个链接", nil)
	}
	overrides := make(map[int]string, len(input.OfflineFailureOverrides))
	for _, override := range input.OfflineFailureOverrides {
		if override.Index < 0 || override.Index >= len(input.Sources) || len(override.ConfirmationToken) != 64 || overrides[override.Index] != "" {
			return SubmitDownloadBatchResult{}, appError(CodeInvalidRequest, "批量离线确认索引无效", nil)
		}
		overrides[override.Index] = override.ConfirmationToken
	}
	result := SubmitDownloadBatchResult{Results: make([]SubmitDownloadBatchItem, 0, len(input.Sources))}
	seen := make(map[string]struct{}, len(input.Sources))
	for index, raw := range input.Sources {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		source := strings.TrimSpace(raw)
		item := SubmitDownloadBatchItem{Index: index}
		if source == "" {
			item.ErrorCode, item.Message = CodeDownloadSourceInvalid, "链接不能为空"
		} else if _, exists := seen[source]; exists {
			item.ErrorCode, item.Message = CodeDownloadSourceInvalid, "重复链接已忽略"
		} else {
			seen[source] = struct{}{}
			displayName := strings.TrimSpace(input.DisplayName)
			if displayName != "" && len(input.Sources) > 1 {
				displayName = fmt.Sprintf("%s #%d", displayName, index+1)
			}
			created, err := s.Submit(ctx, actor, SubmitDownloadInput{OfflineFailureOverrideToken: overrides[index], DownloaderID: input.DownloaderID, MediaLibraryID: input.MediaLibraryID, ProfileID: input.ProfileID, DisplayName: displayName, Priority: input.Priority, Source: DownloadSourceInput{Kind: input.SourceKind, URL: source}}, request)
			if err == nil {
				item.Task = &created
				result.Submitted++
			} else {
				item.ErrorCode, item.Message = ErrorCode(err), ErrorMessage(err)
				var application *AppError
				if errors.As(err, &application) && application.Code == CodeOfflineConfirmationRequired {
					item.OfflineFailureWarning = application.OfflineFailureWarning
				}
			}
		}
		if item.Task == nil {
			result.Failed++
		}
		result.Results = append(result.Results, item)
	}
	return result, nil
}

type DownloadRecognitionIdentity struct {
	TMDBID    int64
	MediaType string
	Source    string
	Status    string
	Locked    bool
	Season    *int
	Episode   *int
}

type downloadSourceEnvelope struct {
	OfflineRequired        *downloadpkg.OfflineRequiredPlan `json:"offline_required,omitempty"`
	ContentSelection       *resourcecontent.Selection       `json:"content_selection,omitempty"`
	ContentSelectionDigest string                           `json:"content_selection_digest,omitempty"`
	SelectionMode          string                           `json:"selection_mode,omitempty"`
	ShareSelection         *cloud.ShareSelection            `json:"share_selection,omitempty"`
	Kind                   string                           `json:"kind"`
	URL                    string                           `json:"url,omitempty"`
	Torrent                []byte                           `json:"torrent,omitempty"`
	Filename               string                           `json:"filename,omitempty"`
	ProviderItemID         string                           `json:"provider_item_id,omitempty"`
	PluginConnectionID     string                           `json:"plugin_connection_id,omitempty"`
	PluginItemID           string                           `json:"plugin_item_id,omitempty"`
	PluginSegmentID        string                           `json:"plugin_segment_id,omitempty"`
	PluginVersionID        string                           `json:"plugin_version_id,omitempty"`
	PluginVariantID        string                           `json:"plugin_variant_id,omitempty"`
}

type downloadJobPayload struct {
	DownloadTaskID        string `json:"download_task_id"`
	SourceSiteID          uint   `json:"source_site_id,omitempty"`
	ResourceAccessVersion int    `json:"resource_access_version,omitempty"`
	ControlIntent         string `json:"control_intent,omitempty"`
	ControlDeleteData     bool   `json:"control_delete_data,omitempty"`
}

type DownloadTaskSummary struct {
	AcquisitionState       string     `json:"acquisition_state,omitempty"`
	OfflineStartedAt       *time.Time `json:"offline_started_at,omitempty"`
	OfflineDeadlineAt      *time.Time `json:"offline_deadline_at,omitempty"`
	OfflineReadyAt         *time.Time `json:"offline_ready_at,omitempty"`
	OfflineStartProvenance string     `json:"offline_start_provenance,omitempty"`
	// Internal observation from the actual insert/idempotency branch. Never sent
	// to clients or inferred from a successful return/time-based heuristic.
	submissionOutcome string
	ShareValidation   *SiteShareValidation  `json:"share_validation,omitempty"`
	SelectionTasks    []DownloadTaskSummary `json:"selection_tasks,omitempty"`
	SelectionPending  int                   `json:"selection_pending,omitempty"`
	SelectionError    string                `json:"selection_error,omitempty"`
	ID                string                `json:"id"`
	JobID             string                `json:"job_id"`
	OwnerID           uint                  `json:"owner_id"`
	DownloaderID      *string               `json:"downloader_id"`
	DownloaderName    string                `json:"downloader_name"`
	ProviderType      string                `json:"provider_type"`
	DisplayName       string                `json:"display_name"`
	JobStatus         string                `json:"job_status"`
	ProviderStatus    string                `json:"provider_status"`
	Phase             string                `json:"phase"`
	ControlPending    bool                  `json:"control_pending,omitempty"`
	Progress          *float64              `json:"progress"`
	BytesCompleted    *int64                `json:"bytes_completed"`
	BytesTotal        *int64                `json:"bytes_total"`
	DownloadSpeed     *int64                `json:"download_speed"`
	UploadSpeed       *int64                `json:"upload_speed"`
	ETASeconds        *int64                `json:"eta_seconds"`
	LastSampledAt     *time.Time            `json:"last_sampled_at"`
	LastErrorCode     string                `json:"last_error_code"`
	LastErrorMessage  string                `json:"last_error_message"`
	CreatedAt         time.Time             `json:"created_at"`
	UpdatedAt         time.Time             `json:"updated_at"`
	FinishedAt        *time.Time            `json:"finished_at"`
	ProfileID         uint                  `json:"profile_id"`
	ProfileRevision   uint64                `json:"profile_revision"`
	ScrapeStatus      string                `json:"scrape_status"`
	ScrapeTitle       string                `json:"scrape_title"`
	ScrapeMediaType   string                `json:"scrape_media_type"`
	ScrapeCategory    string                `json:"scrape_category"`
	ScrapeTMDBID      *int64                `json:"scrape_tmdb_id"`
	ScrapeConfidence  *float64              `json:"scrape_confidence"`
	ScrapeSeason      *int                  `json:"scrape_season"`
	ScrapeEpisode     *int                  `json:"scrape_episode"`
	IdentitySource    string                `json:"identity_source"`
	IdentityStatus    string                `json:"identity_status"`
	IdentityLocked    bool                  `json:"identity_locked"`
	IdentityRevision  uint64                `json:"identity_revision"`
	ManifestFiles     int                   `json:"manifest_file_count"`
	TargetLibraryID   *uint                 `json:"target_library_id"`
	TargetLibraryName string                `json:"target_library_name"`
	WaitReason        *JobWaitReasonDTO     `json:"wait_reason,omitempty"`
	TransferMode      string                `json:"transfer_mode"`
	ConflictPolicy    string                `json:"conflict_policy"`
	RouteKind         string                `json:"route_kind"`
	TransferPhase     string                `json:"transfer_phase"`
	TransferTaskID    string                `json:"transfer_task_id"`
	TransferJobID     string                `json:"transfer_job_id"`
	TransferJobStatus string                `json:"transfer_job_status"`
	CanRetryImport    bool                  `json:"can_retry_import,omitempty"`
	RetryImportHint   string                `json:"retry_import_hint,omitempty"`
	SeedingTaskID     string                `json:"seeding_task_id"`
	SeedingJobID      string                `json:"seeding_job_id"`
	SeedingJobStatus  string                `json:"seeding_job_status"`
	SeedingPhase      string                `json:"seeding_phase"`
	LifecycleScope    string                `json:"lifecycle_scope"`
	ExecutionLocation string                `json:"execution_location"`
	NodeID            *string               `json:"node_id,omitempty"`
	NodeName          string                `json:"node_name,omitempty"`
}

const (
	DownloadListScopeActive  = "active"
	DownloadListScopeHistory = "history"
	DownloadListScopeAll     = "all"
)

func (s *DownloadService) Submit(ctx context.Context, actor Actor, input SubmitDownloadInput, request RequestContext) (result DownloadTaskSummary, resultErr error) {
	defer func() {
		if resultErr == nil {
			return
		}
		fields := map[string]any{"user_id": actor.User.ID, "downloader_id": input.DownloaderID, "error_code": ErrorCode(resultErr)}
		if input.MediaLibraryID != nil {
			fields["library_id"] = *input.MediaLibraryID
		}
		if input.SourceSiteID > 0 {
			fields["site_id"] = input.SourceSiteID
		}
		serverlog.RecordBusiness(ctx, s.log, serverlog.OperationDownloadTask, serverlog.BusinessEvent{Code: "download.request.failed", Stage: "enqueue", Outcome: "failed", Message: "下载请求未获接受，未确认新任务创建；请结合当前权限、下载器与目标路线错误码检查", Fields: fields})
	}()
	if !actor.HasPermission(authz.PermissionDownloadsCreate) {
		return DownloadTaskSummary{}, appError(CodePermissionDenied, "无权创建下载任务", nil)
	}
	downloaderID := strings.TrimSpace(input.DownloaderID)
	if !actor.CanResource(authz.PermissionDownloadsCreate, models.AuthorizationResourceDownloader, downloaderID) {
		return DownloadTaskSummary{}, appError(CodePermissionDenied, "无权使用这个下载器创建任务", nil)
	}
	if input.MediaLibraryID != nil && !actor.CanIngestLibrary(uintID(*input.MediaLibraryID)) {
		return DownloadTaskSummary{}, appError(CodePermissionDenied, "无权向这个媒体库入库", nil)
	}
	return s.submit(ctx, actor.User.ID, input, request, models.DownloadSourceOriginUser, "", "")
}

func (s *DownloadService) submit(ctx context.Context, ownerID uint, input SubmitDownloadInput, request RequestContext, sourceOrigin, ingestSourceKey, providerItemID string) (DownloadTaskSummary, error) {
	var replacingFollowTask *models.DownloadTask
	input.FollowSubscriptionID = strings.TrimSpace(input.FollowSubscriptionID)
	input.FollowResourceFingerprint = strings.TrimSpace(input.FollowResourceFingerprint)
	if (input.FollowSubscriptionID == "") != (input.FollowResourceFingerprint == "") || len(input.FollowSubscriptionID) > 36 || len(input.FollowResourceFingerprint) > 64 {
		return DownloadTaskSummary{}, appError(CodeInvalidRequest, "自动追更幂等标识无效", nil)
	}
	if input.FollowSubscriptionID != "" {
		var existing models.DownloadTask
		if err := s.db.Where("follow_subscription_id = ? AND follow_resource_fingerprint = ?", input.FollowSubscriptionID, input.FollowResourceFingerprint).First(&existing).Error; err == nil {
			if downloadCompletionPending(existing) {
				return DownloadTaskSummary{}, appError("download_completion_pending", "原下载已完成，正在核对原文件并继续入库", nil)
			}
			if existing.LastErrorCode == downloadCancellationPending {
				return DownloadTaskSummary{}, appError(downloadCancellationPending, downloadCancellationMessage, nil)
			}
			if existing.Phase != models.DownloadTaskStatusFailed && existing.Phase != models.DownloadTaskStatusCancelled {
				var job models.Job
				_ = s.db.First(&job, "id = ?", existing.JobID).Error
				return s.observedSubmission(ctx, existing, job.Status, "reused", input.SourceSiteID), nil
			}
			replacingFollowTask = &existing
		} else if err != gorm.ErrRecordNotFound {
			return DownloadTaskSummary{}, err
		}
	}
	var downloaderRecord models.Downloader
	if err := s.db.First(&downloaderRecord, "id = ?", strings.TrimSpace(input.DownloaderID)).Error; err != nil {
		return DownloadTaskSummary{}, downloaderNotFound(err)
	}
	if !downloaderRecord.Enabled {
		return DownloadTaskSummary{}, appError(CodeDownloaderUnavailable, "下载器已停用", nil)
	}
	var source downloadSourceEnvelope
	var displayName string
	var err error
	if strings.TrimSpace(providerItemID) != "" {
		source = downloadSourceEnvelope{Kind: downloadpkg.SourceProviderItem, ProviderItemID: strings.TrimSpace(providerItemID)}
		displayName, err = normalizeDownloadDisplayName(input.DisplayName, "115 中转接管")
	} else {
		source, displayName, err = normalizeDownloadSource(input.Source, input.DisplayName)
	}
	if err != nil {
		return DownloadTaskSummary{}, err
	}
	if source.Kind == downloadpkg.SourceProviderItem && sourceOrigin != models.DownloadSourceOriginProviderIngest {
		return DownloadTaskSummary{}, appError(CodeDownloadSourceInvalid, "内部摄取来源不能由用户提交", nil)
	}
	capabilities, capabilitiesKnown := s.downloader.registry.Capabilities(downloaderRecord.Type)
	if source.Kind == downloadpkg.SourceTorrent && source.ContentSelection == nil && (!capabilitiesKnown || capabilities.NativeOffline) {
		return DownloadTaskSummary{}, appError(CodeDownloadSourceInvalid, "种子文件只能提交到非网盘 BT 下载器", nil)
	}
	if input.SourceSiteID != 0 {
		var site models.Site
		if err := s.db.WithContext(ctx).First(&site, input.SourceSiteID).Error; err != nil {
			return DownloadTaskSummary{}, appError(CodeSiteUnavailable, "站点不存在或已停用", err)
		}
		if err := validateSelectedSiteDownloadSource(downloaderRecord, source, input.Source.selectionOrigin, ownerID, site); err != nil {
			return DownloadTaskSummary{}, err
		}
	}
	if isCloudShareSource(source.Kind) {
		sourceOrigin = models.DownloadSourceOriginShare
	}
	if normalizeExecutionLocation(downloaderRecord.ExecutionLocation) == models.NodeLocationRemote && downloaderRecord.Type == models.DownloaderTypePan115Offline && source.Kind == downloadpkg.SourceURL && !strings.HasPrefix(strings.ToLower(source.URL), "magnet:") {
		return DownloadTaskSummary{}, appError(CodeTransferRouteUnsupported, "传输节点首版只支持磁力离线下载；普通 HTTP(S) URL 请使用主 Server 的 115 下载器", nil)
	}
	if normalizeExecutionLocation(downloaderRecord.ExecutionLocation) == models.NodeLocationRemote && downloaderRecord.Type == models.DownloaderTypePan115Offline && input.MediaLibraryID == nil {
		return DownloadTaskSummary{}, appError(CodeMediaLibraryStorageUnavailable, "传输节点下载必须选择唯一的最终媒体库", nil)
	}
	if source.ContentSelection != nil {
		if err := s.downloader.validateContentSelectionExecutor(downloaderRecord, downloadpkg.Source{Kind: source.Kind, URL: source.URL, Torrent: source.Torrent, ContentSelection: source.ContentSelection, AllFilesVerified: source.SelectionMode == "verified_all"}); err != nil {
			return DownloadTaskSummary{}, err
		}
		// Full-coverage proof does not change a selective executor's mode. Only
		// the separately admitted local native-offline compatibility route may
		// use ordinary URI parameters at execution.
		if source.SelectionMode == "verified_all" && !s.downloader.verifiedAllExecutor(downloaderRecord, downloadpkg.Source{Kind: source.Kind, URL: source.URL, Torrent: source.Torrent, ContentSelection: source.ContentSelection, AllFilesVerified: true}) {
			source.SelectionMode = "files"
		}
	}
	if source.Kind == downloadpkg.SourceQuarkShare && downloaderRecord.Type != models.DownloaderTypeQuarkShare || downloaderRecord.Type == models.DownloaderTypeQuarkShare && source.Kind != downloadpkg.SourceQuarkShare && source.Kind != downloadpkg.SourceProviderItem {
		return DownloadTaskSummary{}, appError(CodeDownloadSourceInvalid, "夸克分享接收器只接收夸克分享，不支持离线下载", nil)
	}
	if normalizeExecutionLocation(downloaderRecord.ExecutionLocation) == models.NodeLocationRemote && downloaderRecord.Type == models.DownloaderTypeQuarkShare && (source.Kind != downloadpkg.SourceQuarkShare || source.ShareSelection == nil) {
		return DownloadTaskSummary{}, appError(CodeDownloadSourceInvalid, "节点夸克转存需要先预览分享并选择文件，不能直接提交未确认的分享或接管目录", nil)
	}
	if source.Kind == downloadpkg.SourcePan115Share && (!capabilitiesKnown || !capabilities.ShareReceive || downloaderRecord.Type != models.DownloaderTypePan115Offline) {
		return DownloadTaskSummary{}, appError(CodeDownloadSourceInvalid, "所选下载器不支持 115 分享转存", nil)
	}
	var profile models.MediaClassificationProfile
	var target *downloadTargetSnapshot
	if input.MediaLibraryID != nil || isCloudShareSource(source.Kind) || source.Kind == downloadpkg.SourceProviderItem {
		requested := uint(0)
		if input.MediaLibraryID != nil {
			requested = *input.MediaLibraryID
		}
		var err error
		target, profile, err = s.resolveDownloadTarget(ctx, downloaderRecord, requested, source.Kind)
		if err != nil {
			return DownloadTaskSummary{}, err
		}
	} else {
		profileQuery := s.db
		if input.ProfileID == 0 {
			profileQuery = profileQuery.Where("code = ?", "default-v1")
		} else {
			profileQuery = profileQuery.Where("id = ?", input.ProfileID)
		}
		if err := profileQuery.First(&profile).Error; err != nil {
			return DownloadTaskSummary{}, appError(CodeMediaLibraryProfileUnavailable, "媒体分类规则不存在", err)
		}
	}
	shareValidation := input.shareValidation
	if isCloudShareSource(source.Kind) {
		if shareValidation == nil {
			var err error
			shareValidation, err = s.validateShareSubmission(ctx, ownerID, downloaderRecord.ID, source.Kind, source.URL)
			if err != nil {
				return DownloadTaskSummary{}, err
			}
		}
		if err := shareValidation.guard(s.db.WithContext(ctx), ownerID, downloaderRecord.ID, source.URL); err != nil {
			return DownloadTaskSummary{}, err
		}
	}
	rules, err := classification.DecodeStrict([]byte(profile.RulesJSON))
	if err != nil {
		return DownloadTaskSummary{}, appError(CodeProfileValidation, "媒体分类规则无效", err)
	}
	canonicalRules, err := classification.CanonicalJSON(rules)
	if err != nil {
		return DownloadTaskSummary{}, appError(CodeProfileValidation, "媒体分类规则无效", err)
	}
	organization, err := storedProfileOrganizationConfig(profile)
	if err != nil {
		return DownloadTaskSummary{}, appError(CodeProfileValidation, "媒体识别与命名配置无效", err)
	}
	routeKind := ""
	if target != nil {
		routeKind = target.RouteKind
	}
	staging, err := s.settings.SnapshotForRoute(ctx, downloaderRecord.Type, routeKind)
	if err != nil {
		return DownloadTaskSummary{}, err
	}
	if input.Priority < -100 || input.Priority > 100 {
		return DownloadTaskSummary{}, appError(CodeInvalidRequest, "下载优先级无效", nil)
	}
	if input.RecognitionOverride != nil {
		input.RecognitionOverride.MediaType = strings.ToLower(strings.TrimSpace(input.RecognitionOverride.MediaType))
		if input.RecognitionOverride.TMDBID <= 0 || (input.RecognitionOverride.MediaType != "movie" && input.RecognitionOverride.MediaType != "tv") {
			return DownloadTaskSummary{}, appError(CodeInvalidRequest, "下载任务媒体身份无效", nil)
		}
		input.RecognitionOverride.Source = strings.TrimSpace(input.RecognitionOverride.Source)
		input.RecognitionOverride.Status = strings.TrimSpace(input.RecognitionOverride.Status)
		if input.RecognitionOverride.Source == "" {
			input.RecognitionOverride.Source = mediaIdentitySourceManual
		}
		if input.RecognitionOverride.Status == "" {
			input.RecognitionOverride.Status = mediaIdentityStatusVerified
		}
		if !validDownloadIdentityBinding(*input.RecognitionOverride) {
			return DownloadTaskSummary{}, appError(CodeInvalidRequest, "下载任务媒体身份来源无效", nil)
		}
	}
	taskID := uuid.NewString()
	rawSource, err := json.Marshal(source)
	if err != nil {
		return DownloadTaskSummary{}, err
	}
	encryptedSource, err := s.credentials.Encrypt(downloadSourcePurpose(taskID), string(rawSource))
	if err != nil {
		return DownloadTaskSummary{}, err
	}
	now := time.Now().UTC()
	seedingPolicy := SeedingPolicySnapshot{CompletionMode: models.SeedingCompletionAll}
	if capabilitiesKnown && capabilities.Seeding {
		seedingPolicy.MinimumSeedMinutes = 1440
		seedingPolicy.MinimumRatio = 1
	}
	if capabilitiesKnown && capabilities.Seeding && s.seeding != nil {
		seedingPolicy, err = s.seeding.Snapshot()
		if err != nil {
			return DownloadTaskSummary{}, err
		}
	}
	executionLocation := normalizeExecutionLocation(downloaderRecord.ExecutionLocation)
	if strings.TrimSpace(input.PluginID) != "" {
		sourceOrigin = models.DownloadSourceOriginPlugin
	}
	record := models.DownloadTask{ID: taskID, OwnerID: ownerID, DownloaderID: &downloaderRecord.ID, DownloaderName: downloaderRecord.Name, ProviderType: downloaderRecord.Type, ExecutionLocation: executionLocation, NodeID: downloaderRecord.NodeID, NodeName: downloaderRecord.NodeName, ProviderTag: "omc-" + taskID, SourceCiphertext: encryptedSource, StagingAbsolutePath: staging.AbsolutePath, IngestSourceKey: strings.TrimSpace(ingestSourceKey), SourceOrigin: sourceOrigin, PluginID: strings.TrimSpace(input.PluginID), PluginVersion: strings.TrimSpace(input.PluginVersion), PluginConnectionID: strings.TrimSpace(input.PluginConnectionID), PluginResourceClaimID: strings.TrimSpace(input.PluginResourceClaimID), FollowSubscriptionID: input.FollowSubscriptionID, FollowResourceFingerprint: input.FollowResourceFingerprint, ProfileID: profile.ID, ProfileRevision: profile.Revision, ProfileRulesJSON: canonicalRules, ProfileBuiltinRecognitionPacksJSON: organization.BuiltinRecognitionPacksJSON, ProfileRecognitionRulesJSON: organization.RecognitionRulesJSON, SeedingCleanupEnabled: seedingPolicy.CleanupEnabled, SeedingMinimumMinutes: seedingPolicy.MinimumSeedMinutes, SeedingMinimumRatio: seedingPolicy.MinimumRatio, SeedingCompletionMode: seedingPolicy.CompletionMode, DisplayName: displayName, Phase: models.DownloadTaskStatusQueued, CreatedAt: now, UpdatedAt: now}
	record.ContentSelectionRequired = source.ContentSelection != nil
	selectionGroup, err := s.prepareBTSelectionGroup(ownerID, downloaderRecord, source, staging.AbsolutePath, input)
	if err != nil {
		return DownloadTaskSummary{}, err
	}
	if selectionGroup != nil {
		record.BTSelectionGroupID = selectionGroup.ID
		record.StagingAbsolutePath = selectionGroup.Workspace
	}
	if executionLocation == models.NodeLocationRemote {
		if record.NodeID == nil || strings.TrimSpace(record.NodeName) == "" {
			return DownloadTaskSummary{}, appError(CodeDownloaderUnavailable, "下载器的传输节点绑定不完整", nil)
		}
		record.ProtocolVersion = nodeprotocol.VersionV1
	}
	if input.RecognitionOverride != nil {
		// Every internal override has already been verified through GetByID.
		// Locked distinguishes a user correction from a direct identity binding;
		// it does not make the verified TMDB/season facts less authoritative for
		// transfer routing.
		if input.RecognitionOverride.Locked || input.ForceRecognitionOverride {
			record.RecognitionOverrideTMDBID = cloneInt64(&input.RecognitionOverride.TMDBID)
			record.RecognitionOverrideMediaType = input.RecognitionOverride.MediaType
		}
		record.IdentitySource = input.RecognitionOverride.Source
		record.IdentityStatus = input.RecognitionOverride.Status
		record.IdentityLocked = input.RecognitionOverride.Locked
		record.IdentityRevision = 1
		record.RecognitionOverrideSeason = cloneInt(input.RecognitionOverride.Season)
		record.RecognitionOverrideEpisode = cloneInt(input.RecognitionOverride.Episode)
		identity := MediaIdentitySnapshot{Version: 1, Revision: 1, Source: input.RecognitionOverride.Source, Status: input.RecognitionOverride.Status, Locked: input.RecognitionOverride.Locked, TMDBID: cloneInt64(&input.RecognitionOverride.TMDBID), MediaType: input.RecognitionOverride.MediaType, Title: displayName, Season: cloneInt(input.RecognitionOverride.Season), Episode: cloneInt(input.RecognitionOverride.Episode)}
		if rawIdentity, marshalErr := json.Marshal(identity); marshalErr == nil {
			record.IdentitySnapshotJSON = string(rawIdentity)
		}
	}
	if isCloudShareDownloader(downloaderRecord.Type) {
		record.StagingStorageID = downloaderRecord.StorageID
		record.StagingRelativePath = "/"
		if downloaderRecord.Type == models.DownloaderTypeQuarkShare {
			record.StagingRelativePath = downloaderRecord.ProviderDirectoryPath
			if record.StagingRelativePath == "" {
				record.StagingRelativePath = "/"
			}
			record.StagingProviderDirectoryID = strings.TrimSpace(downloaderRecord.ProviderDirectoryID)
		}
		if executionLocation == models.NodeLocationRemote {
			record.StagingProviderDirectoryID = strings.TrimSpace(downloaderRecord.ProviderDirectoryID)
		}
	}
	if target != nil {
		// The media-library intake directory is an override only for share
		// receive and internally adopted provider items. Ordinary 115 offline
		// downloads must keep using the downloader's own configured directory.
		if executionLocation != models.NodeLocationRemote && (isCloudShareSource(source.Kind) || source.Kind == downloadpkg.SourceProviderItem) {
			record.StagingProviderDirectoryID = target.IngestProviderRootID
		}
		record.TargetLibraryID = &target.LibraryID
		record.TargetLibraryName = target.LibraryName
		record.TargetStorageID = &target.StorageID
		record.TargetStorageType = target.StorageType
		record.TargetConnectionID = target.ConnectionID
		record.TargetProviderRootID = target.ProviderRootID
		record.TargetStorageRoot = target.StorageRoot
		record.TargetRelativeRoot = target.RelativeRoot
		record.SourceDataSourceJSON = target.SourceDataSourceJSON
		record.TargetDataSourceJSON = target.TargetDataSourceJSON
		record.TransferRouteKind = target.RouteKind
		record.TransferRouteVersion = target.RouteVersion
		record.TransferMode = target.TransferMode
		record.ConflictPolicy = target.ConflictPolicy
		if input.PreserveExistingVersions {
			record.ConflictPolicy = models.MediaLibraryConflictRename
		}
		record.MovieDirectoryTemplate = organization.MovieDirectoryTemplate
		record.MovieFilenameTemplate = organization.MovieFilenameTemplate
		record.TVDirectoryTemplate = organization.TVDirectoryTemplate
		record.TVFilenameTemplate = organization.TVFilenameTemplate
	}
	if executionLocation == models.NodeLocationRemote {
		_, revision, digest, err := nodeTaskRoutePlan(s.db, downloaderRecord, record.StagingAbsolutePath, requestedTargetID(record.TargetLibraryID))
		if err != nil {
			return DownloadTaskSummary{}, err
		}
		record.RoutePlanRevision, record.RoutePlanDigest = revision, digest
	}
	if err := s.freezeOfflineAcquisition(ctx, &record, downloaderRecord, source); err != nil {
		return DownloadTaskSummary{}, err
	}
	confirmation, replay, err := s.prepareOfflineConfirmation(ctx, &record, input)
	if err != nil {
		return DownloadTaskSummary{}, err
	}
	if replay != nil {
		return *replay, nil
	}
	job, err := s.queue.EnqueueWith(EnqueueJobInput{OwnerID: ownerID, JobType: "download", Priority: input.Priority, DisplayName: displayName, Provider: downloaderRecord.Type, ResourceKey: downloadQueueResourceKey(downloaderRecord), Payload: downloadJobPayload{DownloadTaskID: taskID, SourceSiteID: input.SourceSiteID, ResourceAccessVersion: 1}}, func(tx *gorm.DB, job models.Job) error {
		current, err := NewAuthorizationService(tx).Resolve(ownerID)
		if err != nil {
			return err
		}
		if !current.CanResource(authz.PermissionDownloadsCreate, models.AuthorizationResourceDownloader, downloaderRecord.ID) || (input.MediaLibraryID != nil && !current.CanIngestLibrary(uintID(*input.MediaLibraryID))) || (input.SourceSiteID != 0 && !current.CanResource(authz.PermissionDiscoveryRead, models.AuthorizationResourceSite, uintID(input.SourceSiteID))) {
			return appError(CodePermissionDenied, "当前权限不允许创建这个下载或入库任务", nil)
		}
		if isCloudShareSource(source.Kind) {
			if err := shareValidation.guard(tx, ownerID, downloaderRecord.ID, source.URL); err != nil {
				return err
			}
		}
		if input.BeforePersist != nil {
			if err := input.BeforePersist(tx); err != nil {
				return err
			}
		}
		if input.SourceSiteID != 0 {
			var site models.Site
			if err := tx.First(&site, input.SourceSiteID).Error; err != nil {
				return appError(CodeSiteUnavailable, "站点不存在或已停用", err)
			}
			if err := validateSelectedSiteDownloadSource(downloaderRecord, source, input.Source.selectionOrigin, ownerID, site); err != nil {
				return err
			}
		}
		if executionLocation == models.NodeLocationRemote {
			if err := validateQuarkNodeTaskAdmission(tx, downloaderRecord, record); err != nil {
				return err
			}
			_, revision, digest, routeErr := nodeTaskRoutePlan(tx, downloaderRecord, record.StagingAbsolutePath, requestedTargetID(record.TargetLibraryID))
			if routeErr != nil {
				return routeErr
			}
			if revision != record.RoutePlanRevision || digest != record.RoutePlanDigest {
				return appError(CodeConflict, "下载器的传输节点或路径映射已变化，请重新提交任务", nil)
			}
		}
		if err := consumeOfflineConfirmationTx(tx, record, input, confirmation, current.User.AuthzVersion, s.queue.clock.Now(), s.downloader); err != nil {
			return err
		}
		record.JobID = job.ID
		if input.FollowSubscriptionID != "" {
			// Releasing the failed occurrence and accepting its replacement are
			// one commit. Validation/permission/lifecycle/AfterPersist failure
			// must leave the original completed package's binding untouched.
			var previous models.DownloadTask
			err := tx.Where("follow_subscription_id = ? AND follow_resource_fingerprint = ?", input.FollowSubscriptionID, input.FollowResourceFingerprint).First(&previous).Error
			if err == nil {
				if replacingFollowTask == nil || previous.ID != replacingFollowTask.ID || previous.OwnerID != ownerID || (previous.LastErrorCode == downloadCancellationPending || previous.OfflineStopPending) && !(previous.LastErrorCode == CodeOfflineDeadlineExceeded && (record.OfflineKind == "" || record.OfflineAccountNamespace != previous.OfflineAccountNamespace)) || downloadCompletionPending(previous) || previous.Phase != models.DownloadTaskStatusFailed && previous.Phase != models.DownloadTaskStatusCancelled {
					return appError(CodeConflict, "原追更下载任务状态已变化，请重试", nil)
				}
				release := downloadIdentityObservedQuery(tx, *replacingFollowTask).Where("phase = ?", replacingFollowTask.Phase).Updates(map[string]any{"follow_subscription_id": "", "follow_resource_fingerprint": ""})
				if release.Error != nil {
					return release.Error
				}
				if release.RowsAffected != 1 {
					return appError(CodeConflict, "原追更下载任务状态已变化，请重试", nil)
				}
			} else if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
		}
		if err := tx.Create(&record).Error; err != nil {
			return err
		}
		if err := attachBTSelectionRef(tx, selectionGroup, record, source, s.credentials); err != nil {
			return err
		}
		if input.AfterPersist != nil {
			if err := input.AfterPersist(tx, record); err != nil {
				return err
			}
		}
		metadata := map[string]any{"downloader_id": downloaderRecord.ID, "provider_type": downloaderRecord.Type, "source_kind": source.Kind}
		if record.TargetLibraryID != nil {
			metadata["media_library_id"] = *record.TargetLibraryID
		}
		metadata["source_origin"] = sourceOrigin
		return s.audit.Record(tx, &ownerID, "download.create", "download_task", taskID, "success", metadata, request)
	})
	if err != nil {
		if input.FollowSubscriptionID != "" {
			var existing models.DownloadTask
			if queryErr := s.db.Where("follow_subscription_id = ? AND follow_resource_fingerprint = ?", input.FollowSubscriptionID, input.FollowResourceFingerprint).First(&existing).Error; queryErr == nil && existing.Phase != models.DownloadTaskStatusFailed && existing.Phase != models.DownloadTaskStatusCancelled {
				var existingJob models.Job
				_ = s.db.First(&existingJob, "id = ?", existing.JobID).Error
				return s.observedSubmission(ctx, existing, existingJob.Status, "reused", input.SourceSiteID), nil
			}
		}
		return DownloadTaskSummary{}, err
	}
	return s.observedSubmission(ctx, record, job.Status, "created", input.SourceSiteID), nil
}

func validDownloadIdentityBinding(identity DownloadRecognitionIdentity) bool {
	switch identity.Source {
	case mediaIdentitySourceManual:
		return identity.Locked && identity.Status == mediaIdentityStatusVerified
	case mediaIdentitySourceDirectID:
		return !identity.Locked && (identity.Status == mediaIdentityStatusVerified || identity.Status == mediaIdentityStatusProvisional)
	case mediaIdentitySourceAutomatic, mediaIdentitySourceAI:
		return !identity.Locked && (identity.Status == mediaIdentityStatusVerified || identity.Status == mediaIdentityStatusProvisional)
	default:
		return false
	}
}

func downloadQueueResourceKey(record models.Downloader) string {
	if record.Type == models.DownloaderTypeQBittorrent {
		// Submission/monitoring workers remain bounded by the high global guard,
		// while qBittorrent owns actual active-download and queue limits.
		return ""
	}
	return "downloader:" + record.ID
}

// AdoptProviderItem creates one ordinary durable download task for a direct
// child discovered below a media-library intake root. The source identity is
// encrypted like every other download source and the hash is the only
// deduplication fact stored in plaintext.
func (s *DownloadService) AdoptProviderItem(ctx context.Context, libraryID uint, providerItemID, displayName string) (bool, error) {
	providerItemID = strings.TrimSpace(providerItemID)
	if libraryID == 0 || providerItemID == "" || len(providerItemID) > 128 || strings.ContainsAny(providerItemID, "\x00\r\n") {
		return false, appError(CodeDownloadSourceInvalid, "115 中转接管来源无效", nil)
	}
	var library models.MediaLibrary
	if err := s.db.WithContext(ctx).Where("id = ? AND enabled = ? AND ingest_enabled = ?", libraryID, true, true).First(&library).Error; err != nil {
		return false, appError(CodeMediaLibraryStorageUnavailable, "自动摄取媒体库不存在或已停用", err)
	}
	if library.IngestDownloaderID == nil || library.IngestOwnerID == nil || *library.IngestOwnerID == 0 {
		return false, appError(CodeMediaLibraryStorageUnavailable, "自动摄取媒体库配置不完整", nil)
	}
	var storage models.Storage
	if err := s.db.WithContext(ctx).First(&storage, library.StorageID).Error; err != nil || storage.Type != models.StorageTypePan115 || storage.ConnectionID == nil {
		return false, appError(CodeMediaLibraryStorageUnavailable, "自动摄取媒体库 Storage 不可用", err)
	}
	// Legacy MediaLibrary sweeps and Downloader life-event sweeps intentionally
	// share one Connection-scoped claim domain. A provider item observed through
	// both paths must still create exactly one durable pipeline.
	keyBytes := sha256.Sum256([]byte(fmt.Sprintf("pan115:%d:%s", *storage.ConnectionID, providerItemID)))
	ingestKey := fmt.Sprintf("%x", keyBytes[:])
	var existing int64
	if err := s.db.WithContext(ctx).Model(&models.DownloadTask{}).Where("ingest_source_key = ?", ingestKey).Count(&existing).Error; err != nil {
		return false, err
	}
	if existing > 0 {
		return false, nil
	}
	name, err := normalizeDownloadDisplayName(displayName, "115 中转接管")
	if err != nil {
		return false, err
	}
	targetID := library.ID
	createdTask, err := s.submit(ctx, *library.IngestOwnerID, SubmitDownloadInput{DownloaderID: *library.IngestDownloaderID, MediaLibraryID: &targetID, DisplayName: name, Source: DownloadSourceInput{Kind: downloadpkg.SourceProviderItem}}, RequestContext{}, models.DownloadSourceOriginProviderIngest, ingestKey, providerItemID)
	if err != nil {
		// The partial unique index is the concurrency authority. If another
		// sweep won the race, treat this attempt as an idempotent no-op.
		if queryErr := s.db.WithContext(ctx).Model(&models.DownloadTask{}).Where("ingest_source_key = ?", ingestKey).Count(&existing).Error; queryErr == nil && existing > 0 {
			return false, nil
		}
		return false, err
	}
	serverlog.OperationPan115ShareIngest.Event(s.log.Info()).Str("task_id", createdTask.ID).Uint("library_id", library.ID).Uint("connection_id", *storage.ConnectionID).Msg(serverlog.OperationPan115ShareIngest.Message("已创建中转内容接管任务"))
	return true, nil
}

// AdoptDownloaderProviderItem claims one direct child of a 115 downloader's
// configured directory. The downloader, rather than a media-library intake
// directory, owns the event-listening boundary.
func (s *DownloadService) AdoptDownloaderProviderItem(ctx context.Context, downloaderID string, libraryID uint, providerItemID, displayName string) (bool, error) {
	downloaderID = strings.TrimSpace(downloaderID)
	providerItemID = strings.TrimSpace(providerItemID)
	if downloaderID == "" || providerItemID == "" || len(providerItemID) > 128 || strings.ContainsAny(providerItemID, "\x00\r\n") {
		return false, appError(CodeDownloadSourceInvalid, "115 生活事件接管来源无效", nil)
	}
	var downloader models.Downloader
	if err := s.db.WithContext(ctx).Where("id = ? AND enabled = ? AND auto_listen_life_events = ?", downloaderID, true, true).First(&downloader).Error; err != nil || downloader.Type != models.DownloaderTypePan115Offline || downloader.StorageID == nil || downloader.OwnerID == 0 || strings.TrimSpace(downloader.ProviderDirectoryID) == "" {
		return false, appError(CodeDownloaderUnavailable, "115 自动监听下载器不存在或配置不完整", err)
	}
	var sourceStorage models.Storage
	if err := s.db.WithContext(ctx).First(&sourceStorage, *downloader.StorageID).Error; err != nil || sourceStorage.Type != models.StorageTypePan115 || sourceStorage.ConnectionID == nil {
		return false, appError(CodeDownloaderStorageUnavailable, "115 自动监听下载目录不可用", err)
	}
	var library models.MediaLibrary
	if err := s.db.WithContext(ctx).Where("default_ingest_connection_id = ? AND enabled = ?", *sourceStorage.ConnectionID, true).First(&library).Error; err != nil {
		return false, appError(CodeMediaLibraryStorageUnavailable, "该 115 连接尚未设置自动监听默认入库媒体库", err)
	}
	// libraryID is retained only for compatibility with the old internal
	// enqueuer signature. The Connection-scoped database default is authoritative
	// and the caller cannot redirect a life-event item to another library.
	_ = libraryID
	var targetStorage models.Storage
	if err := s.db.WithContext(ctx).First(&targetStorage, library.StorageID).Error; err != nil || targetStorage.Type != models.StorageTypePan115 || targetStorage.ConnectionID == nil || *targetStorage.ConnectionID != *sourceStorage.ConnectionID {
		return false, appError(CodeMediaLibraryStorageUnavailable, "自动监听目标媒体库与下载器不属于同一 115", err)
	}
	keyBytes := sha256.Sum256([]byte(fmt.Sprintf("pan115:%d:%s", *sourceStorage.ConnectionID, providerItemID)))
	ingestKey := fmt.Sprintf("%x", keyBytes[:])
	var existing int64
	if err := s.db.WithContext(ctx).Model(&models.DownloadTask{}).Where("ingest_source_key = ?", ingestKey).Count(&existing).Error; err != nil {
		return false, err
	}
	if existing > 0 {
		return false, nil
	}
	name, err := normalizeDownloadDisplayName(displayName, "115 生活事件接管")
	if err != nil {
		return false, err
	}
	targetID := library.ID
	createdTask, err := s.submit(ctx, downloader.OwnerID, SubmitDownloadInput{DownloaderID: downloader.ID, MediaLibraryID: &targetID, DisplayName: name, Source: DownloadSourceInput{Kind: downloadpkg.SourceProviderItem}}, RequestContext{}, models.DownloadSourceOriginProviderIngest, ingestKey, providerItemID)
	if err != nil {
		if queryErr := s.db.WithContext(ctx).Model(&models.DownloadTask{}).Where("ingest_source_key = ?", ingestKey).Count(&existing).Error; queryErr == nil && existing > 0 {
			return false, nil
		}
		return false, err
	}
	serverlog.OperationPan115ShareIngest.Event(s.log.Info()).Str("task_id", createdTask.ID).Str("downloader_id", downloader.ID).Uint("library_id", library.ID).Uint("connection_id", *sourceStorage.ConnectionID).Msg(serverlog.OperationPan115ShareIngest.Message("已创建生活事件接管任务"))
	return true, nil
}

type downloadTargetSnapshot struct {
	LibraryID              uint
	LibraryName            string
	StorageID              uint
	StorageType            string
	ConnectionID           *uint
	ProviderRootID         string
	StorageRoot            string
	RelativeRoot           string
	TransferMode           string
	ConflictPolicy         string
	MovieDirectoryTemplate string
	MovieFilenameTemplate  string
	TVDirectoryTemplate    string
	TVFilenameTemplate     string
	IngestProviderRootID   string
	SourceDataSourceJSON   string
	TargetDataSourceJSON   string
	RouteKind              string
	RouteVersion           int
}

func (s *DownloadService) resolveDownloadTarget(ctx context.Context, downloader models.Downloader, requested uint, sourceKind string) (*downloadTargetSnapshot, models.MediaClassificationProfile, error) {
	if requested == 0 {
		return nil, models.MediaClassificationProfile{}, appError(CodeMediaLibraryStorageUnavailable, "请选择明确的目标媒体库", nil)
	}
	var library models.MediaLibrary
	if err := s.db.Where("id = ? AND enabled = ?", requested, true).First(&library).Error; err != nil {
		return nil, models.MediaClassificationProfile{}, appError(CodeMediaLibraryStorageUnavailable, "目标媒体库不存在或已停用", err)
	}
	return s.snapshotDownloadTarget(ctx, downloader, library, sourceKind)
}

func (s *DownloadService) snapshotDownloadTarget(ctx context.Context, downloader models.Downloader, library models.MediaLibrary, sourceKinds ...string) (*downloadTargetSnapshot, models.MediaClassificationProfile, error) {
	sourceKind := ""
	if len(sourceKinds) > 0 {
		sourceKind = sourceKinds[0]
	}
	return s.buildDownloadTargetSnapshot(ctx, downloader, library, sourceKind, true)
}

func (s *DownloadService) List(actor Actor, limit int) ([]DownloadTaskSummary, error) {
	items, _, err := s.ListScoped(actor, DownloadListScopeAll, limit)
	return items, err
}

// ReconcileManagedProviderTags removes bounded legacy qBittorrent labels only
// after the durable task already owns a real provider hash. Per-downloader
// failures are isolated so one unavailable qBittorrent instance cannot turn
// Server startup or unrelated downloads into a failure.
func (s *DownloadService) ReconcileManagedProviderTags(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	var tasks []models.DownloadTask
	if err := s.db.WithContext(ctx).
		Where("provider_type = ? AND provider_tag <> '' AND provider_task_id <> '' AND provider_task_id NOT LIKE ? AND downloader_id IS NOT NULL", models.DownloaderTypeQBittorrent, "tag:%").
		Order("updated_at, id").
		Limit(limit).
		Find(&tasks).Error; err != nil {
		return 0, err
	}
	cleaned := 0
	unavailable := map[string]struct{}{}
	for index := range tasks {
		if err := ctx.Err(); err != nil {
			return cleaned, err
		}
		task := &tasks[index]
		if task.DownloaderID == nil {
			continue
		}
		if _, skip := unavailable[*task.DownloaderID]; skip {
			continue
		}
		_, client, err := s.downloader.client(*task.DownloaderID)
		if err != nil {
			unavailable[*task.DownloaderID] = struct{}{}
			downloadOperation(task.ProviderType, task.SourceOrigin).Event(s.log.Warn()).Str("task_id", task.ID).Str("error_code", ErrorCode(err)).Msg(serverlog.OperationDownloadTask.Message("存量受管标签清理跳过不可用下载器"))
			continue
		}
		if err := s.cleanupManagedProviderTag(ctx, task, client); err != nil {
			unavailable[*task.DownloaderID] = struct{}{}
			downloadOperation(task.ProviderType, task.SourceOrigin).Event(s.log.Warn()).Str("task_id", task.ID).Str("error_code", ErrorCode(err)).Msg(serverlog.OperationDownloadTask.Message("存量受管标签清理暂时失败"))
			continue
		}
		cleaned++
	}
	return cleaned, nil
}

func (s *DownloadService) cleanupManagedProviderTag(ctx context.Context, task *models.DownloadTask, client downloadpkg.Client) error {
	if task == nil || task.ProviderType != models.DownloaderTypeQBittorrent || strings.TrimSpace(task.ProviderTag) == "" || !isEstablishedProviderTask(task.ProviderTaskID) {
		return nil
	}
	if retain, ok := client.(interface{ RetainManagedTag() bool }); ok && retain.RetainManagedTag() {
		return nil
	}
	if task.SourceCiphertext != "" {
		plain, err := s.credentials.Decrypt(downloadSourcePurpose(task.ID), task.SourceCiphertext)
		if err != nil {
			return err
		}
		var source downloadSourceEnvelope
		if json.Unmarshal([]byte(plain), &source) != nil {
			return appError("download_source_invalid", "下载来源记录无效", nil)
		}
		if source.SelectionMode == "files" || source.ContentSelection != nil {
			return nil
		}
	}
	cleaner, ok := client.(downloadpkg.ManagedTagCleaner)
	if !ok {
		return errManagedTagCleanupUnsupported
	}
	tag := task.ProviderTag
	if err := cleaner.DeleteManagedTag(ctx, tag); err != nil {
		return err
	}
	now := time.Now().UTC()
	result := s.db.WithContext(ctx).Model(&models.DownloadTask{}).
		Where("id = ? AND provider_tag = ? AND provider_task_id = ?", task.ID, tag, task.ProviderTaskID).
		Updates(map[string]any{"provider_tag": "", "updated_at": now})
	if result.Error != nil {
		return appError("download_managed_tag_state_failed", "下载器标签清理状态保存失败", result.Error)
	}
	if result.RowsAffected == 1 {
		task.ProviderTag = ""
	} else {
		// Another worker/startup reconciliation may have cleared or replaced the
		// durable marker after the provider accepted deleteTags. Refresh the
		// caller's snapshot so this worker does not keep deleting a stale tag.
		var current models.DownloadTask
		if err := s.db.WithContext(ctx).Select("provider_tag", "provider_task_id").First(&current, "id = ?", task.ID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				task.ProviderTag = ""
				return nil
			}
			return appError("download_managed_tag_state_failed", "下载器标签清理状态读取失败", err)
		}
		task.ProviderTag = current.ProviderTag
		task.ProviderTaskID = current.ProviderTaskID
	}
	downloadOperation(task.ProviderType, task.SourceOrigin).Event(s.log.Info()).Str("task_id", task.ID).Msg(serverlog.OperationDownloadTask.Message("已清理 qBittorrent 受管标签"))
	return nil
}

func (s *DownloadService) ListScoped(actor Actor, scope string, limit int) ([]DownloadTaskSummary, int64, error) {
	if !actor.Can(authz.PermissionDownloadsReadAll) && !actor.Can(authz.PermissionDownloadsReadOwn) {
		return nil, 0, appError(CodePermissionDenied, "无权查看下载任务", nil)
	}
	scope = strings.TrimSpace(scope)
	if scope == "" {
		scope = DownloadListScopeActive
	}
	if scope != DownloadListScopeActive && scope != DownloadListScopeHistory && scope != DownloadListScopeAll {
		return nil, 0, appError(CodeInvalidRequest, "下载任务范围无效", nil)
	}
	if limit < 1 {
		limit = 100
	}
	if limit > 200 {
		limit = 200
	}
	query := s.db.Model(&models.DownloadTask{}).
		Where("download_tasks.history_cleared_at IS NULL").
		Joins("JOIN jobs AS download_scope_job ON download_scope_job.id = download_tasks.job_id").
		Joins("LEFT JOIN transfer_tasks AS transfer_scope ON transfer_scope.download_task_id = download_tasks.id").
		Joins("LEFT JOIN jobs AS transfer_scope_job ON transfer_scope_job.id = transfer_scope.job_id").
		Joins("LEFT JOIN seeding_tasks AS seeding_scope ON seeding_scope.download_task_id = download_tasks.id").
		Joins("LEFT JOIN jobs AS seeding_scope_job ON seeding_scope_job.id = seeding_scope.job_id")
	if !actor.Can(authz.PermissionDownloadsReadAll) {
		query = query.Where("download_tasks.owner_id = ?", actor.User.ID)
	}
	historySQL := `(download_tasks.phase = ? OR download_scope_job.status = ? OR (download_scope_job.status = ? AND (transfer_scope.id IS NULL OR (transfer_scope_job.status IN ? AND (seeding_scope.id IS NULL OR seeding_scope_job.status = ?)))))`
	historyArgs := []any{models.DownloadTaskStatusCancelled, models.JobStatusCancelled, models.JobStatusCompleted, []string{models.JobStatusCompleted, models.JobStatusCancelled}, models.JobStatusCompleted}
	switch scope {
	case DownloadListScopeHistory:
		query = query.Where(historySQL, historyArgs...)
	case DownloadListScopeActive:
		query = query.Where("NOT "+historySQL, historyArgs...)
	}
	var total int64
	if err := query.Session(&gorm.Session{}).Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var records []models.DownloadTask
	if err := query.Select("download_tasks.*").Order("download_tasks.created_at DESC, download_tasks.id DESC").Limit(limit).Find(&records).Error; err != nil {
		return nil, 0, err
	}
	jobIDs := make([]string, 0, len(records))
	for _, record := range records {
		jobIDs = append(jobIDs, record.JobID)
	}
	jobs := map[string]string{}
	resources := map[string]jobResourceAccess{}
	waitReasons := map[string]*JobWaitReasonDTO{}
	transfers := map[string]transferProjectionRow{}
	type seedingSummary struct {
		ID             string
		DownloadTaskID string
		JobID          string
		Phase          string
		JobStatus      string
	}
	seeding := map[string]seedingSummary{}
	if len(jobIDs) > 0 {
		var rows []models.Job
		if err := s.db.Where("id IN ?", jobIDs).Find(&rows).Error; err != nil {
			return nil, 0, err
		}
		loadedResources, resourceErr := jobResourceAccessRows(s.db, rows)
		if resourceErr != nil {
			return nil, 0, resourceErr
		}
		resources = loadedResources
		jobDTOs := make([]JobDTO, len(rows))
		reader := s.queue
		if reader == nil {
			reader = NewQueueService(s.db, s.audit)
		}
		if err := reader.projectJobWaitReasons(actor, rows, jobDTOs); err != nil {
			return nil, 0, err
		}
		for i, job := range rows {
			jobs[job.ID] = job.Status
			waitReasons[job.ID] = jobDTOs[i].WaitReason
		}
	}
	if len(records) > 0 {
		taskIDs := make([]string, 0, len(records))
		for _, record := range records {
			taskIDs = append(taskIDs, record.ID)
		}
		var rows []transferProjectionRow
		if err := transferWithDownload(s.db).
			Select(transferRetryColumns+", transfer.job_id, transfer.phase, transfer.owner_id").
			Where("transfer.download_task_id IN ?", taskIDs).
			Scan(&rows).Error; err != nil {
			return nil, 0, err
		}
		for _, transfer := range rows {
			transfers[transfer.DownloadTaskID] = transfer
		}
		var seedingRows []seedingSummary
		if err := s.db.Table("seeding_tasks AS seeding").
			Select("seeding.id, seeding.download_task_id, seeding.job_id, seeding.phase, jobs.status AS job_status").
			Joins("LEFT JOIN jobs ON jobs.id = seeding.job_id").
			Where("seeding.download_task_id IN ?", taskIDs).
			Find(&seedingRows).Error; err != nil {
			return nil, 0, err
		}
		for _, item := range seedingRows {
			seeding[item.DownloadTaskID] = item
		}
	}
	items := make([]DownloadTaskSummary, 0, len(records))
	for _, record := range records {
		item := downloadTaskSummary(record, jobs[record.JobID])
		item.WaitReason = waitReasons[record.JobID]
		if blocked, err := downloadCapacityBlocked(s.db, record); err != nil {
			return nil, 0, err
		} else if blocked {
			item.AcquisitionState = "waiting_capacity"
			if item.WaitReason == nil {
				item.WaitReason = &JobWaitReasonDTO{Code: "downloader_capacity", Message: "等待所选下载器的并发名额，已有任务继续运行"}
			}
		}
		if item.AcquisitionState == "observing" && (item.WaitReason == nil || item.WaitReason.Code == "retry_at") {
			item.WaitReason = &JobWaitReasonDTO{Code: "download_observation_pending", Message: "原下载仍在进行，等待下一次状态核对"}
		}
		if transfer, ok := transfers[record.ID]; ok {
			item.TransferPhase = transfer.Phase
			item.TransferTaskID = transfer.ID
			item.TransferJobID = transfer.JobID
			item.TransferJobStatus = transfer.JobStatus
			if item.JobStatus == models.JobStatusCompleted {
				s.queue.projectImportRetry(actor, &transfer, resources[record.JobID])
				item.CanRetryImport, item.RetryImportHint = transfer.CanRetryImport, transfer.RetryImportHint
			}
		}
		if seed, ok := seeding[record.ID]; ok {
			item.SeedingTaskID = seed.ID
			item.SeedingJobID = seed.JobID
			item.SeedingJobStatus = seed.JobStatus
			item.SeedingPhase = seed.Phase
		}
		item.LifecycleScope = downloadLifecycleScope(item)
		if !resources[record.JobID].visible(actor) {
			item = safeDownloadTaskSummary(item)
		}
		items = append(items, downloadSummaryForActor(actor, record, item))
	}
	return items, total, nil
}

func downloadLifecycleScope(item DownloadTaskSummary) string {
	if item.Phase == models.DownloadTaskStatusCancelled || item.JobStatus == models.JobStatusCancelled {
		return DownloadListScopeHistory
	}
	if item.JobStatus != models.JobStatusCompleted {
		return DownloadListScopeActive
	}
	if item.TransferTaskID == "" {
		return DownloadListScopeHistory
	}
	if item.TransferJobStatus != models.JobStatusCompleted && item.TransferJobStatus != models.JobStatusCancelled {
		return DownloadListScopeActive
	}
	if item.SeedingTaskID != "" && item.SeedingJobStatus != models.JobStatusCompleted {
		return DownloadListScopeActive
	}
	return DownloadListScopeHistory
}

// Delete removes a terminal OhMyCine record. Default record removal retains
// private control state when the provider is unavailable. deleteData requests
// cleanup of the original task-owned source/temporary files as well.
func (s *DownloadService) Delete(ctx context.Context, actor Actor, id string, deleteData bool, request RequestContext) error {
	var task models.DownloadTask
	if err := s.db.First(&task, "id = ?", strings.TrimSpace(id)).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return downloadTaskNotFound(err)
	}
	var job models.Job
	if err := s.db.First(&job, "id = ?", task.JobID).Error; err != nil {
		return queueNotFound(err)
	}
	if !actor.Can(authz.PermissionDownloadsManageAll) && !actor.Can(authz.PermissionJobsControlAll) && (task.OwnerID != actor.User.ID || !actor.Can(authz.PermissionJobsControlOwn)) {
		return appError(CodePermissionDenied, "无权删除该下载任务", nil)
	}
	preparationCleanup := false
	if deleteData && downloadPreparationCandidate(task) {
		// Eligibility is a read-only check. Actual cleanup runs under the queued
		// control lease after the original submission has exited, then checks
		// these same immutable source/receipt facts again.
		preparationCleanup, _ = s.abandonDownloadPreparation(ctx, task, false)
	}
	if preparationCleanup || downloadSubmissionUnconfirmed(task) || downloadPreparationNeedsControl(task) || task.LastErrorCode == downloadCancellationPending || task.OfflineStopPending {
		if deleteData && !preparationCleanup {
			return appError("downloader_submission_unconfirmed", "原云端操作尚在核对，可先移除记录并保留文件；确认原操作后才能删除数据", nil)
		}
		return s.requestPendingDownloadControl(actor, task.ID, true, request, deleteData)
	}
	if task.HistoryClearedAt != nil {
		return nil
	}
	completedHistory := job.Status == models.JobStatusCompleted
	if !completedHistory && job.Status != models.JobStatusFailed && job.Status != models.JobStatusCancelled {
		return appError(CodeQueueStateConflict, "仅失败、已取消或完整收口的下载历史可以删除", nil)
	}
	// A completed provider download may still have an unfinished transfer or
	// seeding stage. Validate the whole composite before touching the provider;
	// deleteCompletedHistoryRecord repeats this check transactionally before it
	// removes the local facts.
	if completedHistory {
		if err := s.preflightCompletedHistoryDelete(task.ID); err != nil {
			return err
		}
	}
	providerCleanup, err := s.removeProviderTask(ctx, task, deleteData)
	if err != nil {
		if !deleteData {
			// Display removal does not require a reachable provider. Keep the
			// original identity privately for keep-file cancellation instead.
			return s.requestPendingDownloadControl(actor, task.ID, true, request)
		}
		return err
	}
	if completedHistory {
		return s.deleteCompletedHistoryRecord(actor, task.ID, providerCleanup, request)
	}
	return s.deleteLocalRecord(task.ID, job.ID, &actor.User.ID, "download.delete", providerCleanup, request)
}

// CancelPipeline stops further intake and retains source files. Known tasks
// are removed before normal cancellation. An unknown submission keeps a durable
// reconciliation owner while the visible pipeline becomes cancelled history.
func (s *DownloadService) CancelPipeline(ctx context.Context, actor Actor, id string, request RequestContext) error {
	return s.cancelPipeline(ctx, actor, id, request, 0)
}

func (s *DownloadService) cancelPipeline(ctx context.Context, actor Actor, id string, request RequestContext, providerIdentityRetries int) error {
	id = strings.TrimSpace(id)
	var task models.DownloadTask
	if err := s.db.First(&task, "id = ?", id).Error; err != nil {
		return downloadTaskNotFound(err)
	}
	if !actor.Can(authz.PermissionDownloadsManageAll) && !actor.Can(authz.PermissionJobsControlAll) && (task.OwnerID != actor.User.ID || !actor.Can(authz.PermissionJobsControlOwn)) {
		return appError(CodePermissionDenied, "无权取消该下载流水线", nil)
	}
	if downloadSubmissionUnconfirmed(task) || downloadPreparationNeedsControl(task) || task.LastErrorCode == downloadCancellationPending || task.OfflineStopPending {
		err := s.requestPendingDownloadControl(actor, task.ID, false, request)
		if errors.Is(err, errDownloadProviderIdentityChanged) {
			if providerIdentityRetries >= 3 {
				return appError("download_provider_identity_unstable", "下载器任务身份正在变化，请稍后重试", err)
			}
			return s.cancelPipeline(ctx, actor, id, request, providerIdentityRetries+1)
		}
		return err
	}
	providerCleanup, err := s.removeProviderTask(ctx, task, false)
	if err != nil {
		return err
	}
	cleanedProviderTaskID := strings.TrimSpace(task.ProviderTaskID)

	now := time.Now().UTC()
	runningJobIDs := make([]string, 0, 3)
	changedJobs := make([]models.Job, 0, 3)
	err = s.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&task, "id = ?", id).Error; err != nil {
			return downloadTaskNotFound(err)
		}
		// Submit may have returned after the provider cleanup snapshot was read.
		// Never persist a false cancellation for that interleaving. The caller
		// retries provider-first cleanup against the newly discovered identity.
		if strings.TrimSpace(task.ProviderTaskID) != cleanedProviderTaskID {
			return errDownloadProviderIdentityChanged
		}
		if downloadSubmissionUnconfirmed(task) {
			return pendingDownloadSubmissionControl()
		}
		var downloadJob models.Job
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&downloadJob, "id = ?", task.JobID).Error; err != nil {
			return queueNotFound(err)
		}
		jobs := []models.Job{downloadJob}
		var transfer models.TransferTask
		if err := tx.Where("download_task_id = ?", task.ID).First(&transfer).Error; err == nil {
			var job models.Job
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&job, "id = ?", transfer.JobID).Error; err != nil {
				return err
			}
			jobs = append(jobs, job)
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		var seeding models.SeedingTask
		if err := tx.Where("download_task_id = ?", task.ID).First(&seeding).Error; err == nil {
			var job models.Job
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&job, "id = ?", seeding.JobID).Error; err != nil {
				return err
			}
			jobs = append(jobs, job)
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}

		for index := range jobs {
			job := &jobs[index]
			if job.Status == models.JobStatusCancelled {
				continue
			}
			// A completed downstream stage is immutable history. The parent is
			// always cancelled so the complete pipeline has one clear terminal
			// presentation even when provider download already completed.
			if index > 0 && job.Status == models.JobStatusCompleted {
				continue
			}
			if job.Status == models.JobStatusRunning {
				runningJobIDs = append(runningJobIDs, job.ID)
			}
			from := job.Status
			updates := map[string]any{
				"status":             models.JobStatusCancelled,
				"interrupt_status":   "",
				"cancellation_asked": true,
				"next_attempt_at":    nil,
				"finished_at":        now,
				"revision":           job.Revision + 1,
				"updated_at":         now,
			}
			releaseLease(updates)
			if err := tx.Model(job).Updates(updates).Error; err != nil {
				return err
			}
			if err := finalizeTerminalNoIOCatalogJobTx(tx, job.ID); err != nil {
				return err
			}
			if err := tx.Model(&models.JobActionRequest{}).Where("job_id = ? AND response = ''", job.ID).Updates(map[string]any{"response": "closed_by_control", "responded_by": actor.User.ID, "responded_at": now}).Error; err != nil {
				return err
			}
			if err := closeAttempt(tx, *job, models.JobStatusCancelled, "", "", now); err != nil {
				return err
			}
			if err := recordJobEvent(tx, job.ID, "control.cancel_pipeline", from, models.JobStatusCancelled, &actor.User.ID, "", now); err != nil {
				return err
			}
			job.Status = models.JobStatusCancelled
			job.Revision++
			job.UpdatedAt = now
			changedJobs = append(changedJobs, *job)
		}

		if err := tx.Model(&task).Updates(map[string]any{"phase": models.DownloadTaskStatusCancelled, "last_error_code": "", "last_error_message": "", "finished_at": now, "updated_at": now}).Error; err != nil {
			return err
		}
		if err := syncFailedFollowClaims(tx, task.ID, now); err != nil {
			return err
		}
		if err := releaseDownloadAdmissionTx(tx, task, now); err != nil {
			return err
		}
		return s.audit.Record(tx, &actor.User.ID, "download.pipeline_cancel", "download_task", task.ID, "success", map[string]any{"provider_cleanup": providerCleanup}, request)
	})
	if errors.Is(err, errDownloadProviderIdentityChanged) {
		if providerIdentityRetries >= 3 {
			return appError("download_provider_identity_unstable", "下载器任务身份持续变化，未取消本地流水线，请稍后重试", err)
		}
		return s.cancelPipeline(ctx, actor, id, request, providerIdentityRetries+1)
	}
	if err != nil {
		return err
	}
	for _, job := range changedJobs {
		s.queue.publish(job, "job.status_changed")
	}
	s.queue.interruptLocally(runningJobIDs)
	return nil
}

func (s *DownloadService) preflightCompletedHistoryDelete(taskID string) error {
	var task models.DownloadTask
	if err := s.db.First(&task, "id = ?", taskID).Error; err != nil {
		return downloadTaskNotFound(err)
	}
	var downloadJob models.Job
	if err := s.db.First(&downloadJob, "id = ?", task.JobID).Error; err != nil {
		return queueNotFound(err)
	}
	if downloadJob.Status != models.JobStatusCompleted {
		return appError(CodeQueueStateConflict, "下载流水线尚未完整收口，不能删除历史记录", nil)
	}
	var transfer models.TransferTask
	if err := s.db.Where("download_task_id = ?", task.ID).First(&transfer).Error; err == nil {
		var transferJob models.Job
		if err := s.db.First(&transferJob, "id = ?", transfer.JobID).Error; err != nil {
			return err
		}
		if transferJob.Status != models.JobStatusCompleted {
			return appError(CodeQueueStateConflict, "媒体整理尚未成功完成，不能删除下载历史记录", nil)
		}
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	var seeding models.SeedingTask
	if err := s.db.Where("download_task_id = ?", task.ID).First(&seeding).Error; err == nil {
		var seedingJob models.Job
		if err := s.db.First(&seedingJob, "id = ?", seeding.JobID).Error; err != nil {
			return err
		}
		if seedingJob.Status != models.JobStatusCompleted {
			return appError(CodeQueueStateConflict, "做种管理尚未成功完成，不能删除下载历史记录", nil)
		}
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	return nil
}

func (s *DownloadService) removeProviderTask(ctx context.Context, task models.DownloadTask, deleteData bool) (string, error) {
	if deleteData && task.OfflineCompletionMode == downloadpkg.OfflineCompletionRequiredFiles {
		return "", appError(CodeQueueStateConflict, "原下载只确认了所需文件范围，不能据此删除整包云端输出", nil)
	}
	if strings.TrimSpace(task.ProviderTaskID) == "" {
		if downloadSubmissionUnconfirmed(task) {
			return "", pendingDownloadSubmissionControl()
		}
		if !deleteData {
			return "not_submitted", nil
		}
		if task.ProviderType == models.DownloaderTypePluginHTTP {
			if _, err := cleanupPluginDownloadOutput(task); err != nil {
				return "", appError("plugin_download_cleanup_failed", "站点下载暂存清理失败，本地任务记录已保留", nil)
			}
			return "owned_output_deleted", nil
		}
		return "", appError(CodeDownloaderUnavailable, "任务没有可验证的下载器任务身份，无法安全删除源文件", nil)
	}
	if task.DownloaderID == nil {
		return "", appError(CodeDownloaderUnavailable, "原下载器配置已不存在，无法确认删除下载器任务", nil)
	}
	client, err := s.downloader.clientForDownloadTask(ctx, task)
	if err != nil {
		return "", appError(CodeDownloaderUnavailable, "无法连接原下载器，本地任务记录已保留", nil)
	}
	if err := client.Cancel(ctx, task.ProviderTaskID, deleteData); err != nil {
		if providerTaskMissing(err) {
			return "already_missing", nil
		}
		return "", appError(CodeDownloaderUnavailable, "下载器未能删除任务，本地任务记录已保留", nil)
	}
	if deleteData {
		return "task_and_data_deleted", nil
	}
	return "task_deleted_data_retained", nil
}

// A missing provider identity is not proof that an entered submission did not
// commit. Keep the original task/episode reservation until its existing recovery
// path establishes an identity or a definitive rejection. This applies to every
// executor; queued work that has not entered Submit remains cancellable.
func downloadSubmissionUnconfirmed(task models.DownloadTask) bool {
	if strings.TrimSpace(task.ProviderTaskID) != "" {
		return false
	}
	if task.Phase == models.DownloadTaskStatusSubmitting {
		return true
	}
	switch task.LastErrorCode {
	case "downloader_submission_unconfirmed", "downloader_submit_unknown", "downloader_selection_result_unknown", "downloader_share_result_unknown":
		return true
	}
	return false
}

func pendingDownloadSubmissionControl() error {
	const code = "downloader_submission_unconfirmed"
	return appError(code, "原下载提交结果尚未确认，已保留原任务及集数占用；请待原任务核对后重试控制操作", downloadpkg.Error(code, true, nil))
}

// deleteCompletedHistoryRecord removes durable pipeline history after the
// caller has already completed the requested provider cleanup. It never
// performs an additional provider or file operation itself.
func (s *DownloadService) deleteCompletedHistoryRecord(actor Actor, taskID, providerCleanup string, request RequestContext) error {
	deletedJobs := make([]models.Job, 0, 3)
	err := s.db.Transaction(func(tx *gorm.DB) error {
		var task models.DownloadTask
		if err := tx.First(&task, "id = ?", taskID).Error; err != nil {
			return downloadTaskNotFound(err)
		}
		if !actor.Can(authz.PermissionDownloadsManageAll) && (task.OwnerID != actor.User.ID || !actor.Can(authz.PermissionJobsControlOwn)) {
			return appError(CodePermissionDenied, "无权删除该下载历史记录", nil)
		}
		var downloadJob models.Job
		if err := tx.First(&downloadJob, "id = ?", task.JobID).Error; err != nil {
			return err
		}
		if downloadJob.Status != models.JobStatusCompleted {
			return appError(CodeQueueStateConflict, "下载流水线尚未完整收口，不能删除历史记录", nil)
		}

		var transfer models.TransferTask
		transferFound := true
		if err := tx.Where("download_task_id = ?", task.ID).First(&transfer).Error; err != nil {
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			transferFound = false
		}
		var transferJob models.Job
		if transferFound {
			if err := tx.First(&transferJob, "id = ?", transfer.JobID).Error; err != nil {
				return err
			}
			if transferJob.Status != models.JobStatusCompleted {
				return appError(CodeQueueStateConflict, "媒体整理尚未成功完成，不能删除下载历史记录", nil)
			}
		}

		var seeding models.SeedingTask
		seedingFound := true
		if err := tx.Where("download_task_id = ?", task.ID).First(&seeding).Error; err != nil {
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			seedingFound = false
		}
		var seedingJob models.Job
		if seedingFound {
			if err := tx.First(&seedingJob, "id = ?", seeding.JobID).Error; err != nil {
				return err
			}
			if seedingJob.Status != models.JobStatusCompleted {
				return appError(CodeQueueStateConflict, "做种管理尚未成功完成，不能删除下载历史记录", nil)
			}
		}

		metadata := map[string]any{"cleanup": providerCleanup, "transfer_history": transferFound, "seeding_history": seedingFound}
		if task.TargetLibraryID != nil {
			metadata["media_library_id"] = *task.TargetLibraryID
		}
		if err := s.audit.Record(tx, &actor.User.ID, "download.history_delete", "download_task", task.ID, "success", metadata, request); err != nil {
			return err
		}
		if transferFound {
			reorganizationJobs, err := cleanupTransferHistoryDependencies(tx, transfer.ID)
			if err != nil {
				return err
			}
			deletedJobs = append(deletedJobs, reorganizationJobs...)
			if err := tx.Delete(&transfer).Error; err != nil {
				return err
			}
			deletedJobs = append(deletedJobs, transferJob)
		}
		if seedingFound {
			if err := tx.Delete(&seeding).Error; err != nil {
				return err
			}
			deletedJobs = append(deletedJobs, seedingJob)
		}
		if err := releaseDownloadAdmissionTx(tx, task, time.Now().UTC()); err != nil {
			return err
		}
		if err := tx.Delete(&task).Error; err != nil {
			return err
		}
		jobIDs := make([]string, 0, len(deletedJobs)+1)
		for _, child := range deletedJobs {
			jobIDs = append(jobIDs, child.ID)
		}
		jobIDs = append(jobIDs, downloadJob.ID)
		if err := tx.Where("id IN ?", jobIDs).Delete(&models.Job{}).Error; err != nil {
			return err
		}
		deletedJobs = append(deletedJobs, downloadJob)
		return nil
	})
	if err != nil {
		return err
	}
	if s.queue != nil {
		for _, job := range deletedJobs {
			s.queue.publish(job, "job.deleted")
		}
	}
	return nil
}

func (s *DownloadService) finalizeInterrupt(jobID, action string) error {
	if action != "cancel" {
		return nil
	}
	var task models.DownloadTask
	if err := s.db.First(&task, "job_id = ?", jobID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	}
	var job models.Job
	if err := s.db.First(&job, "id = ?", jobID).Error; err != nil {
		return err
	}
	if _, pending, err := pendingDownloadControlTask(s.db, job); err != nil || pending {
		return err
	}
	now := time.Now().UTC()
	return s.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&task).Updates(map[string]any{"phase": models.DownloadTaskStatusCancelled, "last_error_code": "", "last_error_message": "", "finished_at": now, "updated_at": now}).Error; err != nil {
			return err
		}
		return syncFailedFollowClaims(tx, task.ID, now)
	})
}

func (s *DownloadService) deleteLocalRecord(taskID, jobID string, actorID *uint, action, providerCleanup string, request RequestContext) error {
	return s.db.Transaction(func(tx *gorm.DB) error {
		var task models.DownloadTask
		if err := tx.First(&task, "id = ? AND job_id = ?", taskID, jobID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		var job models.Job
		if err := tx.First(&job, "id = ?", jobID).Error; err != nil {
			return err
		}
		if job.Status != models.JobStatusFailed && job.Status != models.JobStatusCancelled {
			return appError(CodeQueueStateConflict, "下载任务尚未进入可删除状态", nil)
		}
		if err := s.audit.Record(tx, actorID, action, "download_task", taskID, "success", map[string]any{"provider_cleanup": providerCleanup}, request); err != nil {
			return err
		}
		if err := releaseDownloadAdmissionTx(tx, task, time.Now().UTC()); err != nil {
			return err
		}
		if err := tx.Delete(&task).Error; err != nil {
			return err
		}
		return tx.Delete(&job).Error
	})
}

func providerTaskMissing(err error) bool {
	code, _ := downloadpkg.ErrorInfo(err)
	return code == "downloader_task_not_found"
}

func downloadTaskNotFound(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return appError(CodeNotFound, "下载任务不存在", err)
	}
	return err
}

func normalizeDownloadSource(input DownloadSourceInput, requestedName string) (downloadSourceEnvelope, string, error) {
	kind := strings.ToLower(strings.TrimSpace(input.Kind))
	source := downloadSourceEnvelope{Kind: kind}
	if input.offlineRequired != nil {
		plan := *input.offlineRequired
		plan.Files = append([]downloadpkg.OfflineRequiredFile(nil), plan.Files...)
		if _, err := plan.Digest(); err != nil {
			return source, "", appError(CodeDownloadSourceInvalid, "离线所需内容意图无效", err)
		}
		source.OfflineRequired = &plan
	}
	if input.ShareSelection != nil {
		if !isCloudShareSource(kind) {
			return source, "", appError(CodeDownloadSourceInvalid, "文件选择只适用于分享转存", nil)
		}
		raw, err := cloud.EncodeSelectedShareSource(input.URL, *input.ShareSelection)
		if err != nil {
			return source, "", appError(CodeDownloadSourceInvalid, "所选文件清单过大或无效，请减少选择", err)
		}
		frozen, err := cloud.DecodeSelectedShareSource(raw)
		if err != nil {
			return source, "", err
		}
		source.ShareSelection = &frozen.Selection
	}
	switch kind {
	case downloadpkg.SourceURL:
		raw := strings.TrimSpace(input.URL)
		if len(raw) == 0 || len(raw) > 16*1024 {
			return source, "", appError(CodeDownloadSourceInvalid, "磁力或 URL 无效", nil)
		}
		parsed, err := url.Parse(raw)
		if err != nil || (parsed.Scheme != "magnet" && parsed.Scheme != "http" && parsed.Scheme != "https") || (parsed.Scheme != "magnet" && (parsed.Host == "" || parsed.User != nil)) {
			return source, "", appError(CodeDownloadSourceInvalid, "仅支持 magnet、HTTP 或 HTTPS 下载源", err)
		}
		if parsed.Scheme == "magnet" && parsed.Query().Get("xt") == "" {
			return source, "", appError(CodeDownloadSourceInvalid, "磁力链接缺少资源标识", nil)
		}
		source.URL = raw
	case downloadpkg.SourcePan115Share:
		raw := strings.TrimSpace(input.URL)
		parsed, err := url.Parse(raw)
		host := ""
		if parsed != nil {
			host = strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
		}
		validHost := host == "115.com" || strings.HasSuffix(host, ".115.com") || host == "115cdn.com" || strings.HasSuffix(host, ".115cdn.com")
		if len(raw) == 0 || len(raw) > 4096 || err != nil || parsed.Scheme != "https" || parsed.User != nil || !validHost {
			return source, "", appError(CodeDownloadSourceInvalid, "115 分享链接无效", err)
		}
		source.URL = raw
	case downloadpkg.SourceQuarkShare:
		normalized, _, err := quark.NormalizeShareLink(input.URL, "")
		if err != nil {
			return source, "", appError(CodeDownloadSourceInvalid, "夸克分享链接无效", nil)
		}
		source.URL = normalized
	case downloadpkg.SourceTorrent:
		filename := filepath.Base(strings.ReplaceAll(strings.TrimSpace(input.Filename), "\\", "/"))
		if len(input.Torrent) == 0 || len(input.Torrent) > downloadpkg.MaxTorrentBytes || !strings.EqualFold(filepath.Ext(filename), ".torrent") || input.Torrent[0] != 'd' {
			return source, "", appError(CodeDownloadTorrentInvalid, "种子文件必须是 4 MiB 以内的有效 .torrent 文件", nil)
		}
		source.Torrent = append([]byte(nil), input.Torrent...)
		source.Filename = filename
	default:
		return source, "", appError(CodeDownloadSourceInvalid, "请选择下载来源类型", nil)
	}
	if input.ContentSelection != nil {
		selection := *input.ContentSelection
		selection.Files = append([]resourcecontent.SelectedFile(nil), selection.Files...)
		source.ContentSelection = &selection
		source.Torrent = append([]byte(nil), input.Torrent...)
		if _, err := downloadpkg.ValidateContentSource(downloadpkg.Source{Kind: source.Kind, URL: source.URL, Torrent: source.Torrent, ContentSelection: source.ContentSelection}); err != nil {
			return source, "", appError(CodeDownloadSourceInvalid, "精确文件选择与原种子不一致，未提交下载", err)
		}
		source.SelectionMode = "files"
		if input.AllFilesVerified {
			candidate := downloadpkg.Source{Kind: source.Kind, URL: source.URL, Torrent: source.Torrent, ContentSelection: source.ContentSelection, AllFilesVerified: true}
			if !downloadpkg.VerifiedAllSource(candidate) {
				return downloadSourceEnvelope{}, "", appError(CodeDownloadSourceInvalid, "完整资源选择证明无效", nil)
			}
			source.SelectionMode = "verified_all"
		}
		source.ContentSelectionDigest, _ = selection.Digest()
	}
	fallbackName := "URL 下载"
	if source.Kind == downloadpkg.SourcePan115Share {
		fallbackName = "115 分享转存"
	}
	if source.Kind == downloadpkg.SourceQuarkShare {
		fallbackName = "夸克分享转存"
	}
	name := strings.Join(strings.Fields(requestedName), " ")
	if name == "" {
		if source.Filename != "" {
			name = strings.TrimSuffix(source.Filename, filepath.Ext(source.Filename))
		} else if strings.HasPrefix(source.URL, "magnet:") {
			name = "磁力下载"
		} else {
			name = fallbackName
		}
	}
	name, err := normalizeDownloadDisplayName(name, fallbackName)
	return source, name, err
}

func normalizeDownloadDisplayName(requestedName, fallback string) (string, error) {
	name := strings.Join(strings.Fields(requestedName), " ")
	if name == "" {
		name = fallback
	}
	if len([]rune(name)) > 256 || validatePublicText(name) != nil {
		return "", appError(CodeInvalidRequest, "下载任务名称无效", nil)
	}
	return name, nil
}

func downloadSourcePurpose(id string) string { return "download-task:" + id + ":source" }

// downloadProgressPercent projects the download stage only. Historical samples
// may predate the adapter unit fix; the durable completed phase is authoritative.
func downloadProgressPercent(record models.DownloadTask) *float64 {
	if record.Phase == models.DownloadTaskStatusCompleted {
		value := 100.0
		return &value
	}
	return cloneFloat64(record.Progress)
}

func downloadTaskSummary(record models.DownloadTask, jobStatus string) DownloadTaskSummary {
	// Older queue exhaustion only finalized Job, leaving a submitting task and
	// an obsolete automatic-retry message. Project that terminal fact too.
	if jobStatus == models.JobStatusFailed && record.Phase != models.DownloadTaskStatusCancelled && record.Phase != models.DownloadTaskStatusCompleted {
		record.Phase = models.DownloadTaskStatusFailed
		record.LastErrorMessage = terminalDownloadFailureMessage(record.LastErrorCode, record.LastErrorMessage)
	}
	return DownloadTaskSummary{AcquisitionState: downloadAcquisitionState(record, jobStatus), OfflineStartedAt: record.OfflineStartedAt, OfflineDeadlineAt: record.OfflineDeadlineAt, OfflineReadyAt: record.OfflineReadyAt, OfflineStartProvenance: record.OfflineStartProvenance, ID: record.ID, JobID: record.JobID, OwnerID: record.OwnerID, DownloaderID: record.DownloaderID, DownloaderName: record.DownloaderName, ProviderType: record.ProviderType, DisplayName: record.DisplayName, JobStatus: jobStatus, ProviderStatus: record.ProviderStatus, Phase: record.Phase, ControlPending: record.OfflineStopPending || record.Phase == models.DownloadTaskStatusCancelled && record.LastErrorCode == downloadCancellationPending, Progress: downloadProgressPercent(record), BytesCompleted: record.BytesCompleted, BytesTotal: record.BytesTotal, DownloadSpeed: record.DownloadSpeed, UploadSpeed: record.UploadSpeed, ETASeconds: record.ETASeconds, LastSampledAt: record.LastSampledAt, LastErrorCode: record.LastErrorCode, LastErrorMessage: record.LastErrorMessage, CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt, FinishedAt: record.FinishedAt, ProfileID: record.ProfileID, ProfileRevision: record.ProfileRevision, ScrapeStatus: record.ScrapeStatus, ScrapeTitle: record.ScrapeTitle, ScrapeMediaType: record.ScrapeMediaType, ScrapeCategory: record.ScrapeCategory, ScrapeTMDBID: record.ScrapeTMDBID, ScrapeConfidence: record.ScrapeConfidence, ScrapeSeason: cloneInt(record.ScrapeSeason), ScrapeEpisode: cloneInt(record.ScrapeEpisode), IdentitySource: record.IdentitySource, IdentityStatus: record.IdentityStatus, IdentityLocked: record.IdentityLocked, IdentityRevision: record.IdentityRevision, ManifestFiles: record.ManifestFileCount, TargetLibraryID: record.TargetLibraryID, TargetLibraryName: record.TargetLibraryName, TransferMode: record.TransferMode, ConflictPolicy: record.ConflictPolicy, RouteKind: record.TransferRouteKind, ExecutionLocation: normalizeExecutionLocation(record.ExecutionLocation), NodeID: record.NodeID, NodeName: record.NodeName}
}

func requestedTargetID(value *uint) uint {
	if value == nil {
		return 0
	}
	return *value
}

type DownloadWorker struct {
	service            *DownloadService
	pollInterval       time.Duration
	reconnectInterval  time.Duration
	pan115PollInterval time.Duration
	heartbeatInterval  time.Duration
	tagCleanupInterval time.Duration
}

func NewDownloadWorker(service *DownloadService) *DownloadWorker {
	return &DownloadWorker{service: service, pollInterval: 2 * time.Second, reconnectInterval: 10 * time.Second, pan115PollInterval: pan115DownloadFallbackPollInterval, heartbeatInterval: pan115DownloadHeartbeatInterval, tagCleanupInterval: managedTagCleanupRetryInterval}
}

func (w *DownloadWorker) Run(ctx context.Context, runtime JobRuntime, job ClaimedJob) (result WorkerResult) {
	if ctx.Err() != nil {
		return WorkerResult{}
	}
	started := time.Now()
	var observedTask models.DownloadTask
	defer func() {
		if observedTask.ID != "" {
			w.recordDownloadEnd(ctx, observedTask, started, result)
		}
	}()
	if pending, pendingErr := w.pendingControl(ctx, job); pendingErr != nil {
		return w.controlPendingResult(job.Job.PayloadJSON)
	} else if pending != nil {
		return *pending
	}
	if w.service != nil && w.service.pluginDownloads != nil {
		var payload downloadJobPayload
		if json.Unmarshal([]byte(job.Job.PayloadJSON), &payload) == nil && payload.DownloadTaskID != "" {
			var provider models.DownloadTask
			if w.service.db.Model(&models.DownloadTask{}).Select("provider_type").First(&provider, "id = ?", payload.DownloadTaskID).Error == nil && provider.ProviderType == models.DownloaderTypePluginHTTP {
				// The plugin executor owns its provider protocol; this wrapper only
				// records the Server task lifecycle and its actual terminal state.
				_ = w.service.db.First(&observedTask, "id = ?", payload.DownloadTaskID).Error
				w.recordDownload(ctx, observedTask, "download.start", "start", "started", "开始执行插件下载任务，后续阶段以插件执行器确认的结果为准", nil)
				return w.service.pluginDownloads.Run(ctx, runtime, job)
			}
		}
	}
	recoveryTask, recovery, recoveryErr := w.completedRecognitionRecoveryTask(job)
	observedTask = recoveryTask
	ctx = serverlog.WithBusinessFields(ctx, downloadBusinessFields(observedTask))
	var sourcePayload downloadJobPayload
	if json.Unmarshal([]byte(job.Job.PayloadJSON), &sourcePayload) == nil && sourcePayload.SourceSiteID > 0 {
		ctx = serverlog.WithBusinessFields(ctx, map[string]any{"site_id": sourcePayload.SourceSiteID})
	}
	if observedTask.ID != "" {
		w.recordDownload(ctx, observedTask, "download.start", "start", "started", fmt.Sprintf("开始执行下载任务 %s，下载器：%s；先复核原任务状态", serverlog.BusinessDisplayName(observedTask.DisplayName), serverlog.BusinessDisplayName(observedTask.DownloaderName)), nil)
	}
	if recoveryErr != nil {
		return w.failure(recoveryTask, recoveryErr)
	} else if recovery {
		if recoveryTask.Phase == models.DownloadTaskStatusCancelled {
			return WorkerResult{}
		}
		if manifest, exists, snapshotErr := completedDownloadManifest(recoveryTask.CompletedManifestJSON); snapshotErr != nil {
			return w.failure(recoveryTask, snapshotErr)
		} else if exists {
			return w.runCompletedRecognitionRecovery(ctx, runtime, recoveryTask, manifest)
		}
		manifestClient, clientErr := w.completedRecognitionManifestClient(ctx, recoveryTask)
		if clientErr != nil {
			return w.failure(recoveryTask, clientErr)
		}
		manifest, manifestErr := manifestClient.Manifest(ctx, recoveryTask.ProviderTaskID)
		if manifestErr != nil {
			return w.failure(recoveryTask, manifestErr)
		}
		if persistErr := w.persistCompletedManifest(&recoveryTask, manifest); persistErr != nil {
			return w.failure(recoveryTask, persistErr)
		}
		return w.runCompletedRecognitionRecovery(ctx, runtime, recoveryTask, manifest)
	}
	task, downloaderRecord, client, source, savePath, err := w.load(ctx, job)
	if task.ID != "" {
		observedTask = task
	}
	if err != nil {
		return w.failure(task, err)
	}
	if task.Phase == models.DownloadTaskStatusCancelled {
		return WorkerResult{}
	}
	if err := w.recoverOfflinePolicy(ctx, job, &task, downloaderRecord, client, source); err != nil {
		return w.failure(task, err)
	}
	if task.OfflineSettledAt != nil && task.OfflineReadyAt == nil {
		return WorkerResult{ErrorCode: firstNonEmpty(task.LastErrorCode, "offline_submission_not_accepted"), ErrorMessage: firstNonEmpty(task.LastErrorMessage, "原云端获取已结束，请重新选择资源后提交")}
	}
	ctx = w.offlineDispatchContext(ctx, job, &task)
	operation := downloadOperation(downloaderRecord.Type, task.SourceOrigin)
	if isCompletedRecognitionRecovery(task) {
		manifestClient, ok := client.(downloadpkg.ManifestClient)
		if !ok {
			return w.failure(task, appError("download_completion_manifest_unavailable", "已完成下载的文件清单不可用", nil))
		}
		manifest, manifestErr := manifestClient.Manifest(ctx, task.ProviderTaskID)
		if manifestErr != nil {
			return w.failure(task, manifestErr)
		}
		if persistErr := w.persistCompletedManifest(&task, manifest); persistErr != nil {
			return w.failure(task, persistErr)
		}
		return w.runCompletedRecognitionRecovery(ctx, runtime, task, manifest)
	}
	if err := w.resetFailedPan115ForExplicitRetry(ctx, &task, client, downloaderRecord.Type); err != nil {
		return w.failure(task, err)
	}
	if task.Phase == models.DownloadTaskStatusPaused && task.ProviderTaskID != "" && (source.ContentSelection == nil || task.ScrapeStatus == "classified" || task.ScrapeStatus == "fallback_unrecognized") {
		resumer, ok := client.(downloadpkg.Resumer)
		if !ok {
			return w.failure(task, downloadpkg.Error("downloader_resume_unsupported", false, nil))
		}
		if err := resumer.Resume(ctx, task.ProviderTaskID); err != nil {
			return w.failure(task, err)
		}
	}
	if task.ProviderTaskID == "" {
		w.recordDownload(ctx, task, "download.provider_submit", "submit", "started", fmt.Sprintf("准备将 %s 提交到下载器 %s；当前尚未取得下载器接受确认", serverlog.BusinessDisplayName(task.DisplayName), serverlog.BusinessDisplayName(task.DownloaderName)), nil)
		active, persistErr := w.updateActiveTask(&task, map[string]any{"phase": models.DownloadTaskStatusSubmitting, "updated_at": time.Now().UTC()})
		if persistErr != nil {
			return WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载任务状态保存失败"}
		}
		if !active {
			return WorkerResult{}
		}
		task.Phase = models.DownloadTaskStatusSubmitting
		metadataOnly := downloaderRecord.Type == models.DownloaderTypeQBittorrent && source.Kind == downloadpkg.SourceURL && strings.HasPrefix(strings.ToLower(strings.TrimSpace(source.URL)), "magnet:")
		var providerTask downloadpkg.Task
		submitRequest := downloadpkg.SubmitRequest{Source: source, SavePath: savePath, Tag: task.ProviderTag, MetadataOnly: metadataOnly, ProviderDirectoryID: task.StagingProviderDirectoryID}
		if task.OfflineClockState == "legacy_unavailable" || task.OfflineKind != "" && (task.OfflineStartedAt != nil || normalizeExecutionLocation(task.ExecutionLocation) == models.NodeLocationRemote && job.Job.AttemptCount > 1 && downloadSubmissionUnconfirmed(task)) {
			resolver, ok := client.(downloadpkg.SubmissionReconciler)
			if !ok {
				return offlineClockWait(task)
			}
			providerTask, err = resolver.ReconcileSubmission(ctx, submitRequest)
		} else {
			providerTask, err = client.Submit(ctx, submitRequest)
		}
		if err != nil {
			if task.OfflineKind != "" && downloadpkg.DefiniteSubmissionNonAcceptance(err) {
				if settleErr := w.settleOfflineNonAcceptance(ctx, job, &task); settleErr != nil {
					return w.telemetryPersistenceFailure(task, task.ProviderTaskID, settleErr)
				}
			}
			if diagnostic, ok := downloadpkg.FailureDiagnosticFromError(err); ok {
				code, retryable := downloadpkg.ErrorInfo(err)
				outcome := "failed"
				if retryable {
					outcome = "waiting"
				}
				if code == "downloader_share_result_unknown" || code == "downloader_selection_result_unknown" || code == "downloader_submit_unknown" {
					outcome = "uncertain"
				}
				fields := map[string]any{"error_code": code, "phase": diagnostic.Stage}
				if diagnostic.ProviderCode != "" {
					fields["reason"] = diagnostic.ProviderCode
				}
				if diagnostic.Timeout {
					fields["action"] = "request_timeout"
				} else if diagnostic.Canceled {
					fields["action"] = "request_canceled"
				}
				w.recordDownload(ctx, task, "download.provider_submit_failed", diagnostic.Stage, outcome, downloadFailureDescription(err, code, retryable), fields)
			}
			return w.failure(task, err)
		}
		if providerTask.ID == "" {
			return w.failure(task, downloadpkg.Error("downloader_response_invalid", false, nil))
		}
		task.ProviderTaskID = providerTask.ID
		phase := models.DownloadTaskStatusDownloading
		if metadataOnly {
			phase = models.DownloadTaskStatusMetadata
		}
		task.Phase = phase
		active, persistErr = w.persistSubmittedTask(&task, phase, providerTask.Status)
		if persistErr != nil {
			return WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载任务状态保存失败"}
		}
		if !active {
			if cleanupErr := w.cancelLateSubmittedProvider(ctx, &task, client); cleanupErr != nil {
				return WorkerResult{ErrorCode: "downloader_control_failed", ErrorMessage: "下载器任务取消失败，请在下载历史中重试删除"}
			}
			return WorkerResult{}
		}
		if _, observeErr := w.observeOffline(ctx, job, &task, providerTask); observeErr != nil {
			return w.failure(task, observeErr)
		}
		w.recordDownload(ctx, task, "download.provider_accepted", "submit", "accepted", "下载器已返回任务身份并完成持久保存；继续跟踪原任务，尚未确认下载完成", nil)
	} else {
		w.recordDownload(ctx, task, "download.provider_reused", "tracking", "reused", "已有持久保存的下载器任务身份，继续核对原任务状态，本次不重新提交下载", nil)
	}
	if metadataClient, ok := client.(downloadpkg.MetadataClient); ok && task.ScrapeStatus != "classified" && task.ScrapeStatus != "fallback_unrecognized" {
		result := w.prepareClassification(ctx, runtime, &task, metadataClient, savePath)
		if result != nil {
			return *result
		}
	}
	_, eventDriven := w.pan115ConnectionID(ctx, downloaderRecord)
	var nextTagCleanupAt time.Time
	for {
		providerTask, err := client.Get(ctx, task.ProviderTaskID)
		if err != nil && task.OfflineKind != "" && (downloadpkg.DefiniteSubmissionNonAcceptance(err) || downloadpkg.OfflineTerminalFailure(err)) {
			var settleErr error
			if downloadpkg.DefiniteSubmissionNonAcceptance(err) {
				settleErr = w.settleOfflineNonAcceptance(ctx, job, &task)
			} else {
				settleErr = w.settleOfflineTerminalFailureOwned(ctx, &job, &task)
			}
			if settleErr != nil {
				return w.telemetryPersistenceFailure(task, task.ProviderTaskID, settleErr)
			}
			return w.failure(task, err)
		}
		if err != nil {
			if ctx.Err() != nil {
				return WorkerResult{}
			}
			if code, _ := downloadpkg.ErrorInfo(err); code == "downloader_task_not_found" && strings.HasPrefix(task.ProviderTaskID, "tag:") {
				return w.failureRetryable(task, err)
			}
			if code, retryable := downloadpkg.ErrorInfo(err); retryable && isEstablishedProviderTask(task.ProviderTaskID) {
				message := qBittorrentReconnectMessage(code)
				if task.LastErrorCode != code || task.LastErrorMessage != message || task.ProviderStatus != "unavailable" {
					if persistErr := w.markProviderReconnectWait(&task, code, message); persistErr != nil {
						return WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载器连接状态保存失败"}
					}
					w.recordDownload(ctx, task, "download.reconnect_wait", "tracking", "waiting", "下载器连接暂时不可用，保留原任务等待连接恢复，不重复提交下载", map[string]any{"error_code": code})
				}
				return w.observationResult(task, w.reconnectInterval)
			}
			return w.failure(task, err)
		}
		durableProviderID := task.ProviderTaskID
		if providerTask.ID != "" && providerTask.ID != task.ProviderTaskID {
			task.ProviderTaskID = providerTask.ID
		}
		wasUnavailable := task.ProviderStatus == "unavailable"
		if err := w.persistTrackedTelemetry(ctx, job, &task, providerTask); err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return WorkerResult{}
			}
			if ErrorCode(err) == CodeQueueLeaseInvalid {
				return WorkerResult{ErrorCode: CodeQueueLeaseInvalid, ErrorMessage: "下载跟踪租约已失效，旧执行器已停止写入"}
			}
			return w.telemetryPersistenceFailure(task, durableProviderID, err)
		}
		if wasUnavailable {
			w.recordDownload(ctx, task, "download.reconnected", "tracking", "confirmed", "下载器连接已恢复，已重新取得原任务状态，继续跟踪原下载", nil)
		}
		if task.ProviderTag != "" && (nextTagCleanupAt.IsZero() || !time.Now().Before(nextTagCleanupAt)) {
			if cleanupErr := w.service.cleanupManagedProviderTag(ctx, &task, client); cleanupErr != nil {
				interval := w.tagCleanupInterval
				if interval <= 0 {
					interval = managedTagCleanupRetryInterval
				}
				nextTagCleanupAt = time.Now().Add(interval)
				operation.Event(w.service.log.Warn()).Str("task_id", task.ID).Str("error_code", ErrorCode(cleanupErr)).Msg(operation.Message("受管标签清理暂时失败，将稍后重试"))
			}
		}
		progress := providerTask.Progress
		var speed *float64
		if providerTask.DownloadSpeed != nil {
			value := float64(*providerTask.DownloadSpeed)
			speed = &value
		}
		if err := runtime.Heartbeat(progress, providerTask.BytesCompleted, providerTask.BytesTotal, speed, providerTask.ETASeconds); err != nil {
			if ctx.Err() != nil {
				return WorkerResult{}
			}
			if ErrorCode(err) == CodeQueueLeaseInvalid {
				return WorkerResult{ErrorCode: CodeQueueLeaseInvalid, ErrorMessage: "下载任务租约已失效"}
			}
			return w.telemetryPersistenceFailure(task, task.ProviderTaskID, err)
		}
		goalReady, offlineErr := w.observeOffline(ctx, job, &task, providerTask)
		if offlineErr != nil {
			return w.failure(task, offlineErr)
		}
		if task.OfflineKind != "" && task.OfflineReadyAt == nil {
			expired, expiryErr := w.service.expireOfflineTask(ctx, task, &job)
			if expiryErr != nil {
				return w.failure(task, expiryErr)
			}
			if expired {
				return w.controlPendingResult(job.Job.PayloadJSON)
			}
			if task.OfflineStartedAt == nil && !offlineDispatchWaiting(providerTask.Status) {
				return offlineClockWait(task)
			}
		}
		if task.OfflineStopPending && task.OfflineReadyAt != nil {
			_ = w.stopOfflineExtras(ctx, &task, client)
		}
		requiredManifest := (*downloadpkg.Manifest)(nil)
		if goalReady && providerTask.Offline != nil && providerTask.Offline.CompletionMode == downloadpkg.OfflineCompletionRequiredFiles && normalizeExecutionLocation(task.ExecutionLocation) == models.NodeLocationServer {
			requiredManifest = providerTask.Offline.ReadyManifest
			providerTask.Completed = requiredManifest != nil
		}
		if providerTask.Completed && (task.OfflineKind == "" || task.OfflineReadyAt != nil) {
			if task.OfflineKind == "" {
				if err := w.service.releaseDownloadAdmission(task); err != nil {
					return w.telemetryPersistenceFailure(task, task.ProviderTaskID, err)
				}
			}
			active, persistErr := w.updateActiveTask(&task, map[string]any{"phase": models.DownloadTaskStatusVerifying, "scrape_status": "completed_unverified", "updated_at": time.Now().UTC()})
			if persistErr != nil {
				return w.telemetryPersistenceFailure(task, task.ProviderTaskID, persistErr)
			}
			if !active {
				return WorkerResult{}
			}
			task.Phase, task.ScrapeStatus = models.DownloadTaskStatusVerifying, "completed_unverified"
			w.recordDownload(ctx, task, "download.provider_completed", "verify", "confirmed", "下载器已报告完成；开始复核真实文件清单及媒体身份，此时尚未确认入库", nil)
			var completedManifest *downloadpkg.Manifest
			var completedSourceManifest *downloadpkg.Manifest
			if manifestClient, ok := client.(downloadpkg.ManifestClient); ok {
				_, _ = w.updateActiveTask(&task, map[string]any{"phase": models.DownloadTaskStatusVerifying, "updated_at": time.Now().UTC()})
				var manifest downloadpkg.Manifest
				var manifestErr error
				if requiredManifest != nil {
					manifest = *requiredManifest
				} else {
					manifest, manifestErr = manifestClient.Manifest(ctx, task.ProviderTaskID)
				}
				if manifestErr != nil {
					if _, retryable := downloadpkg.ErrorInfo(manifestErr); retryable {
						return w.failureRetryable(task, manifestErr)
					}
					if task.TargetLibraryID != nil {
						return w.failure(task, manifestErr)
					}
					_, _ = w.updateActiveTask(&task, map[string]any{"last_error_code": "downloader_manifest_invalid", "last_error_message": "下载完成，但文件清单复核失败", "updated_at": time.Now().UTC()})
				} else if persistErr := w.persistCompletedManifest(&task, manifest); persistErr != nil {
					return w.failure(task, persistErr)
				} else if selectedManifest, verifyErr := w.verifyCompleted(ctx, &task, manifest); verifyErr != nil {
					if task.TargetLibraryID != nil {
						return w.failure(task, verifyErr)
					}
				} else {
					completedManifest = &selectedManifest
					completedSourceManifest = &manifest
				}
			}
			if task.TargetLibraryID != nil {
				if w.pipelineCancelled(task.ID) {
					return WorkerResult{}
				}
				if completedManifest == nil {
					return w.failure(task, appError("transfer_manifest_unavailable", "下载完成但无法取得入库文件清单", nil))
				}
				if w.service.transfers == nil {
					return w.failure(task, appError("transfer_service_unavailable", "入库服务不可用", nil))
				}
				if completedSourceManifest == nil {
					return w.failure(task, appError("transfer_manifest_unavailable", "下载完成但完整文件清单不可用", nil))
				}
				if err := w.service.transfers.EnqueuePackage(task, *completedManifest, *completedSourceManifest); err != nil {
					if errors.Is(err, context.Canceled) {
						return WorkerResult{}
					}
					return w.transferEnqueueFailure(task, err)
				}
			}
			now := time.Now().UTC()
			_, _ = w.updateActiveTask(&task, map[string]any{"phase": models.DownloadTaskStatusCompleted, "finished_at": now, "updated_at": now})
			return WorkerResult{}
		}
		if providerTask.Failed {
			if task.OfflineKind == "" || providerTask.Offline != nil && providerTask.Offline.TerminalFailure {
				if err := w.service.releaseDownloadAdmission(task); err != nil {
					return w.telemetryPersistenceFailure(task, task.ProviderTaskID, err)
				}
			}
			code := providerTask.ErrorCode
			if code == "" {
				code = "downloader_provider_failed"
			}
			_ = w.markFailure(task, code, "下载器报告任务失败", true)
			operation.Event(w.service.log.Error()).Str("task_id", task.ID).Str("downloader_id", downloaderRecord.ID).Str("error_code", code).Int64("duration_ms", time.Since(started).Milliseconds()).Msg(operation.Message("下载器报告任务失败"))
			return WorkerResult{ErrorCode: code, ErrorMessage: "下载器报告任务失败"}
		}
		interval := w.pollInterval
		if eventDriven {
			interval = w.pan115PollInterval
		}
		return w.observationResult(task, interval)
	}
}

func isEstablishedProviderTask(providerTaskID string) bool {
	providerTaskID = strings.TrimSpace(providerTaskID)
	return providerTaskID != "" && !strings.HasPrefix(providerTaskID, "tag:")
}

func qBittorrentReconnectMessage(code string) string {
	if code == "downloader_rate_limited" {
		return "qBittorrent 请求受到限速，正在等待连接恢复"
	}
	return "qBittorrent 暂时不可用，正在等待连接恢复"
}

func (w *DownloadWorker) waitForProviderReconnect(ctx context.Context) error {
	interval := w.reconnectInterval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (w *DownloadWorker) markProviderReconnectWait(task *models.DownloadTask, code, message string) error {
	now := time.Now().UTC()
	result := w.service.db.Model(&models.DownloadTask{}).
		Where("id = ? AND phase <> ?", task.ID, models.DownloadTaskStatusCancelled).
		Updates(map[string]any{
			"provider_status":    "unavailable",
			"last_error_code":    safeLabel(code, 96),
			"last_error_message": safeLabel(message, 512),
			"updated_at":         now,
		})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return context.Canceled
	}
	task.ProviderStatus, task.LastErrorCode, task.LastErrorMessage, task.UpdatedAt = "unavailable", code, message, now
	return nil
}

func (w *DownloadWorker) completedRecognitionRecoveryTask(job ClaimedJob) (models.DownloadTask, bool, error) {
	var payload downloadJobPayload
	if err := json.Unmarshal([]byte(job.Job.PayloadJSON), &payload); err != nil || payload.DownloadTaskID == "" {
		return models.DownloadTask{}, false, appError(CodeInvalidRequest, "下载任务参数无效", err)
	}
	var task models.DownloadTask
	if err := w.service.db.First(&task, "id = ?", payload.DownloadTaskID).Error; err != nil {
		return task, false, err
	}
	if job.Job.JobType != "download" || task.JobID != job.Job.ID || job.Job.OwnerID == nil || *job.Job.OwnerID != task.OwnerID {
		return task, false, errDownloadIdentityChanged
	}
	return task, isCompletedRecognitionRecovery(task), nil
}

// Completion evidence is separate from successful metadata recognition. These
// markers are written only after the provider completion/actual manifest path.
func isCompletedRecognitionRecovery(task models.DownloadTask) bool {
	switch task.ScrapeStatus {
	case "completed_unverified", "completed_unrecognized", "completed_verified":
	default:
		return false
	}
	if task.TargetLibraryID == nil {
		return task.OfflineReadyAt != nil && task.OfflineCompletionMode == downloadpkg.OfflineCompletionRequiredFiles && strings.TrimSpace(task.CompletedManifestJSON) != "" && strings.TrimSpace(task.CompletedManifestJSON) != "{}"
	}
	if task.ProviderTaskID != "" {
		return true
	}
	_, exists, err := completedDownloadManifest(task.CompletedManifestJSON)
	return exists && err == nil
}

func downloadCompletionPending(task models.DownloadTask) bool {
	return task.Phase != models.DownloadTaskStatusCompleted && task.Phase != models.DownloadTaskStatusCancelled && isCompletedRecognitionRecovery(task)
}

func (w *DownloadWorker) completedRecognitionManifestClient(ctx context.Context, task models.DownloadTask) (downloadpkg.ManifestClient, error) {
	if task.ProviderTaskID == "" || task.DownloaderID == nil {
		return nil, appError("download_completion_manifest_unavailable", "已完成下载的文件清单不可用", nil)
	}
	ctx = withCompletedManifestRecovery(ctx)
	_, client, _, err := w.taskDownloaderClient(ctx, &task)
	if err != nil {
		return nil, err
	}
	manifestClient, ok := client.(downloadpkg.ManifestClient)
	if !ok {
		return nil, appError("download_completion_manifest_unavailable", "已完成下载的文件清单不可用", nil)
	}
	return manifestClient, nil
}

func (w *DownloadWorker) runCompletedRecognitionRecovery(ctx context.Context, runtime JobRuntime, task models.DownloadTask, manifest downloadpkg.Manifest) WorkerResult {
	if err := runtime.Heartbeat(task.Progress, task.BytesCompleted, task.BytesTotal, nil, nil); err != nil {
		return WorkerResult{ErrorCode: CodeQueueLeaseInvalid, ErrorMessage: "下载任务租约已失效"}
	}
	if ctx.Err() != nil {
		return WorkerResult{}
	}

	if task.TargetLibraryID == nil {
		if _, err := encodeCompletedDownloadManifest(manifest); err != nil {
			return w.failure(task, err)
		}
		now := w.service.queue.clock.Now()
		if _, err := w.updateActiveTask(&task, map[string]any{"phase": models.DownloadTaskStatusCompleted, "finished_at": now, "updated_at": now}); err != nil {
			return w.failure(task, err)
		}
		return WorkerResult{}
	}

	if task.StagingCategory == "" && strings.TrimSpace(task.ScrapeCategory) != "" {
		task.StagingCategory = task.ScrapeCategory
		active, err := w.updateActiveTask(&task, map[string]any{"staging_category": task.StagingCategory, "updated_at": time.Now().UTC()})
		if err != nil {
			return WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载完成目录快照保存失败"}
		}
		if !active {
			return WorkerResult{}
		}
	}
	selected, err := w.verifyCompleted(ctx, &task, manifest)
	if err != nil {
		return w.failure(task, err)
	}
	if w.service.transfers == nil {
		return w.failure(task, appError("transfer_service_unavailable", "入库服务不可用", nil))
	}
	if w.pipelineCancelled(task.ID) {
		return WorkerResult{}
	}
	if err := w.service.transfers.EnqueuePackage(task, selected, manifest); err != nil {
		if errors.Is(err, context.Canceled) {
			return WorkerResult{}
		}
		return w.transferEnqueueFailure(task, err)
	}
	now := time.Now().UTC()
	active, err := w.updateActiveTask(&task, map[string]any{"phase": models.DownloadTaskStatusCompleted, "last_error_code": "", "last_error_message": "", "finished_at": now, "updated_at": now})
	if err != nil {
		return WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "识别恢复状态保存失败"}
	}
	if !active {
		return WorkerResult{}
	}
	w.recordDownload(ctx, task, "download.manifest_reused", "verify", "confirmed", "已复用原任务保存的完整文件清单并重新确认媒体，整理任务已接受；未重新下载，后续入库查看关联整理任务", map[string]any{"total_count": len(manifest.Files), "selected_count": len(selected.Files)})
	return WorkerResult{}
}

func (w *DownloadWorker) persistCompletedManifest(task *models.DownloadTask, manifest downloadpkg.Manifest) error {
	if err := w.validateSelectedShareManifest(*task, manifest); err != nil {
		return err
	}
	raw, err := encodeCompletedDownloadManifest(manifest)
	if err != nil {
		return err
	}
	active, persistErr := w.updateActiveTask(task, map[string]any{"completed_manifest_json": raw, "updated_at": time.Now().UTC()})
	if persistErr != nil {
		return appError("download_state_persist_failed", "下载完成文件清单保存失败", persistErr)
	}
	if !active {
		return context.Canceled
	}
	task.CompletedManifestJSON = raw
	return nil
}

func encodeCompletedDownloadManifest(manifest downloadpkg.Manifest) (string, error) {
	if !manifest.Complete || len(manifest.Files) == 0 || len(manifest.Files) > maxCompletedManifestFiles {
		return "", appError("download_completion_manifest_invalid", "下载完成文件清单无效", nil)
	}
	seen := make(map[string]struct{}, len(manifest.Files))
	for _, file := range manifest.Files {
		key := transferCleanupFileKey(file)
		if file.Size < 0 || key == "" {
			return "", appError("download_completion_manifest_invalid", "下载完成文件清单无效", nil)
		}
		if _, duplicate := seen[key]; duplicate {
			return "", appError("download_completion_manifest_invalid", "下载完成文件清单包含重复文件", nil)
		}
		seen[key] = struct{}{}
	}
	raw, err := json.Marshal(manifest)
	if err != nil || len(raw) > maxCompletedManifestBytes {
		return "", appError("download_completion_manifest_invalid", "下载完成文件清单过大", err)
	}
	return string(raw), nil
}

func completedDownloadManifest(raw string) (downloadpkg.Manifest, bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "{}" {
		return downloadpkg.Manifest{}, false, nil
	}
	if len(raw) > maxCompletedManifestBytes {
		return downloadpkg.Manifest{}, true, appError("download_completion_manifest_invalid", "下载完成文件清单过大", nil)
	}
	var manifest downloadpkg.Manifest
	if err := json.Unmarshal([]byte(raw), &manifest); err != nil {
		return manifest, true, appError("download_completion_manifest_invalid", "下载完成文件清单无效", err)
	}
	canonical, err := encodeCompletedDownloadManifest(manifest)
	if err != nil {
		return manifest, true, err
	}
	if canonical != raw {
		return manifest, true, appError("download_completion_manifest_invalid", "下载完成文件清单不是规范格式", nil)
	}
	return manifest, true, nil
}

func (w *DownloadWorker) resetFailedPan115ForExplicitRetry(ctx context.Context, task *models.DownloadTask, client downloadpkg.Client, providerType string) error {
	if task.OfflineKind != "" || providerType != models.DownloaderTypePan115Offline || task.Phase != models.DownloadTaskStatusFailed || task.ProviderTaskID == "" {
		return nil
	}
	providerTask, err := client.Get(ctx, task.ProviderTaskID)
	if err != nil {
		if !providerTaskMissing(err) {
			return err
		}
	} else if !providerTask.Failed {
		// A Server-side failure can coexist with a healthy or already-completed
		// 115 task. Keep that provider task and let the normal reconciliation
		// path continue from it instead of creating a duplicate offline task.
		return nil
	}
	serverlog.OperationPan115OfflineDownload.Event(w.service.log.Info()).Str("task_id", task.ID).Msg(serverlog.OperationPan115OfflineDownload.Message("用户重试失败的离线任务，正在清理旧任务记录"))
	if err == nil {
		if err := client.Cancel(ctx, task.ProviderTaskID, false); err != nil && !providerTaskMissing(err) {
			return err
		}
	}
	updates := map[string]any{
		"provider_task_id":   "",
		"provider_output_id": "",
		"provider_status":    "",
		"phase":              models.DownloadTaskStatusQueued,
		"progress":           nil,
		"bytes_completed":    nil,
		"bytes_total":        nil,
		"download_speed":     nil,
		"upload_speed":       nil,
		"eta_seconds":        nil,
		"last_sampled_at":    nil,
		"last_error_code":    "",
		"last_error_message": "",
		"finished_at":        nil,
		"updated_at":         time.Now().UTC(),
	}
	active, persistErr := w.updateActiveTask(task, updates)
	if persistErr != nil {
		return appError("download_state_persist_failed", "下载任务重试状态保存失败", persistErr)
	}
	if !active {
		return context.Canceled
	}
	task.ProviderTaskID, task.ProviderOutputID, task.ProviderStatus = "", "", ""
	task.Phase, task.Progress, task.BytesCompleted, task.BytesTotal = models.DownloadTaskStatusQueued, nil, nil, nil
	task.DownloadSpeed, task.UploadSpeed, task.ETASeconds, task.LastSampledAt = nil, nil, nil, nil
	task.LastErrorCode, task.LastErrorMessage, task.FinishedAt = "", "", nil
	return nil
}

func (w *DownloadWorker) pan115ConnectionID(ctx context.Context, record models.Downloader) (uint, bool) {
	if record.Type != models.DownloaderTypePan115Offline || normalizeExecutionLocation(record.ExecutionLocation) == models.NodeLocationRemote || record.StorageID == nil || w.service == nil || w.service.providerEvents == nil {
		return 0, false
	}
	var storage models.Storage
	if err := w.service.db.WithContext(ctx).Select("connection_id").First(&storage, *record.StorageID).Error; err != nil || storage.ConnectionID == nil || *storage.ConnectionID == 0 {
		return 0, false
	}
	return *storage.ConnectionID, true
}

func (w *DownloadWorker) waitForPan115Poll(ctx context.Context, runtime JobRuntime, connectionID uint, generation *uint64, taskID string) error {
	pollInterval := w.pan115PollInterval
	if pollInterval <= 0 {
		pollInterval = pan115DownloadFallbackPollInterval
	}
	heartbeatInterval := w.heartbeatInterval
	if heartbeatInterval <= 0 || heartbeatInterval >= pollInterval {
		heartbeatInterval = pollInterval / 2
	}
	if heartbeatInterval <= 0 {
		heartbeatInterval = time.Second
	}
	poll := time.NewTimer(pollInterval)
	heartbeat := time.NewTicker(heartbeatInterval)
	defer poll.Stop()
	defer heartbeat.Stop()
	for {
		current, wake := w.service.providerEvents.snapshot(connectionID)
		if current != *generation {
			*generation = current
			serverlog.OperationPan115OfflineDownload.Event(w.service.log.Info()).Str("task_id", taskID).Uint("connection_id", connectionID).Msg(serverlog.OperationPan115OfflineDownload.Message("收到生活事件，立即复核离线任务状态"))
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
			current, _ = w.service.providerEvents.snapshot(connectionID)
			*generation = current
			serverlog.OperationPan115OfflineDownload.Event(w.service.log.Info()).Str("task_id", taskID).Uint("connection_id", connectionID).Msg(serverlog.OperationPan115OfflineDownload.Message("收到生活事件，立即复核离线任务状态"))
			return nil
		case <-poll.C:
			serverlog.OperationPan115OfflineDownload.Event(w.service.log.Debug()).Str("task_id", taskID).Uint("connection_id", connectionID).Msg(serverlog.OperationPan115OfflineDownload.Message("补偿轮询到期，复核离线任务状态"))
			return nil
		case <-heartbeat.C:
			if err := runtime.Heartbeat(nil, nil, nil, nil, nil); err != nil {
				return err
			}
		}
	}
}

func (w *DownloadWorker) prepareClassification(ctx context.Context, runtime JobRuntime, task *models.DownloadTask, client downloadpkg.MetadataClient, savePath string) *WorkerResult {
	started := time.Now()
	w.recordDownload(ctx, *task, "download.metadata_wait", "metadata", "waiting", "等待下载器返回完整文件清单，取得可信媒体身份后再设置下载分类", nil)
	for {
		manifest, err := client.Manifest(ctx, task.ProviderTaskID)
		if err != nil {
			if code, _ := downloadpkg.ErrorInfo(err); code == "downloader_task_not_found" && strings.HasPrefix(task.ProviderTaskID, "tag:") {
				reconcileErr := downloadpkg.Error("downloader_submission_unconfirmed", true, err)
				result := w.failureRetryable(*task, reconcileErr)
				return &result
			}
			if code, retryable := downloadpkg.ErrorInfo(err); retryable && isEstablishedProviderTask(task.ProviderTaskID) {
				if persistErr := w.markProviderReconnectWait(task, code, "下载器文件清单暂时不可用，保留原任务等待状态恢复"); persistErr != nil {
					result := WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载器连接状态保存失败"}
					return &result
				}
				result := w.observationResult(*task, w.reconnectInterval)
				return &result
			}
			result := w.failure(*task, err)
			return &result
		}
		if manifest.Complete && len(manifest.Files) > 0 {
			w.recordDownload(ctx, *task, "download.metadata_ready", "metadata", "confirmed", fmt.Sprintf("下载器文件清单已就绪，共 %d 项，开始核对作品、季集与分类", len(manifest.Files)), map[string]any{"total_count": len(manifest.Files)})
			if err := client.Pause(ctx, task.ProviderTaskID); err != nil {
				result := w.failure(*task, err)
				return &result
			}
			active, persistErr := w.updateActiveTask(task, map[string]any{"phase": models.DownloadTaskStatusClassifying, "manifest_file_count": len(manifest.Files), "updated_at": time.Now().UTC()})
			if persistErr != nil {
				result := WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载任务状态保存失败"}
				return &result
			}
			if !active {
				result := WorkerResult{}
				return &result
			}
			match, matchErr := w.classify(ctx, *task, manifest)
			if matchErr == nil && match.Confident {
				// Persist the match before provider routing, but do not mark it as
				// classified until category assignment and resume both succeed. A
				// retry must re-enter this phase after any provider-side failure.
				if err := w.persistScrape(task, match, "matched", len(manifest.Files)); err != nil {
					result := WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "刮削结果保存失败"}
					return &result
				}
				if err := w.routeCategory(ctx, task, client, savePath, match.Category, "classified", "", ""); err != nil {
					result := w.failure(*task, err)
					return &result
				}
				if err := runtime.Checkpoint(map[string]any{"stage": "categorized"}); err != nil {
					result := WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载任务检查点保存失败"}
					return &result
				}
				w.recordDownload(ctx, *task, "download.classified", "classification", "confirmed", fmt.Sprintf("识别为 %s，下载器分类 %s 已设置并恢复原任务；尚未移动或入库媒体", serverlog.BusinessDisplayName(match.Title), serverlog.BusinessDisplayName(match.Category)), map[string]any{"title": match.Title, "media_type": match.MediaType, "total_count": len(manifest.Files), "duration_ms": time.Since(started).Milliseconds()})
				return nil
			}
			code := classificationFallbackCode(matchErr, match)
			message := classificationFallbackMessage(code)
			match.Category = "未识别"
			if err := w.persistScrape(task, match, "fallback_unrecognized", len(manifest.Files)); err != nil {
				result := WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "刮削降级结果保存失败"}
				return &result
			}
			w.recordDownload(ctx, *task, "download.classification_unrecognized", "classification", "partial", "媒体身份未达到可信阈值，准备归入未识别分类；未把分类计划记为已完成入库", map[string]any{"reason": code, "total_count": len(manifest.Files), "duration_ms": time.Since(started).Milliseconds()})
			if err := w.routeCategory(ctx, task, client, savePath, match.Category, "fallback_unrecognized", code, message); err != nil {
				result := w.failure(*task, err)
				return &result
			}
			if err := runtime.Checkpoint(map[string]any{"stage": "categorized", "fallback_reason": code}); err != nil {
				result := WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载任务检查点保存失败"}
				return &result
			}
			return nil
		}
		if err := runtime.Heartbeat(nil, nil, nil, nil, nil); err != nil {
			result := WorkerResult{ErrorCode: CodeQueueLeaseInvalid, ErrorMessage: "下载任务租约已失效"}
			return &result
		}
		result := w.observationResult(*task, w.pollInterval)
		return &result
	}
}

type scrapeMatch struct {
	Title            string
	MediaType        string
	Category         string
	TMDBID           *int64
	Confidence       *float64
	Year             *int
	Season           *int
	Episode          *int
	Confident        bool
	CredentialSource string
	CredentialKind   string
	IdentityStatus   string
	IdentitySource   string
}

var downloadYearPattern = regexp.MustCompile(`(?:^|[. _(-])((?:19|20)\d{2})(?:[. _)-]|$)`)

func (w *DownloadWorker) classify(ctx context.Context, task models.DownloadTask, manifest downloadpkg.Manifest) (scrapeMatch, error) {
	rules, err := classification.DecodeStrict([]byte(task.ProfileRulesJSON))
	if err != nil {
		return scrapeMatch{}, appError(CodeProfileValidation, "媒体分类规则快照无效", err)
	}
	_, recognitionRules, err := canonicalRecognitionRules([]byte(firstNonEmpty(task.ProfileRecognitionRulesJSON, "[]")))
	if err != nil {
		return scrapeMatch{}, appError(CodeProfileValidation, "媒体识别规则快照无效", err)
	}
	packCodes, err := parseBuiltinPackCodes(task.ProfileBuiltinRecognitionPacksJSON)
	if err != nil {
		return scrapeMatch{}, appError(CodeProfileValidation, "内置媒体识别词包快照无效", err)
	}
	if len(manifest.Files) == 0 {
		return scrapeMatch{}, appError(CodeTMDBUnavailable, "文件清单中没有可识别的视频文件", nil)
	}
	result := scrapeMatch{CredentialSource: "none"}
	var client mediaRecognitionLookup
	if w.service.metadata != nil {
		metadataClient, source, kind, clientErr := w.service.metadata.clientWithCredentialInfo()
		result.CredentialSource, result.CredentialKind = source, kind
		if clientErr == nil {
			client = metadataClient
		}
	}
	boundTMDBID := cloneInt64(task.RecognitionOverrideTMDBID)
	boundMediaType := strings.TrimSpace(task.RecognitionOverrideMediaType)
	boundSeason := cloneInt(task.RecognitionOverrideSeason)
	boundEpisode := cloneInt(task.RecognitionOverrideEpisode)
	boundSource := mediaIdentitySourceManual
	boundStatus := mediaIdentityStatusVerified
	if identity, identityErr := downloadCanonicalIdentityBinding(task); identityErr != nil {
		return result, identityErr
	} else if identity != nil {
		boundTMDBID = cloneInt64(&identity.TMDBID)
		boundMediaType = identity.MediaType
		boundSeason = cloneInt(identity.Season)
		boundEpisode = cloneInt(identity.Episode)
		boundSource, boundStatus = identity.Source, identity.Status
	}
	// v48 could recover the legacy identity columns without materializing the
	// versioned JSON snapshot. Treat a previously selected automatic TMDB item
	// as a one-time binding, revalidate it with GetByID, and let persistScrape
	// write the complete snapshot. Never infer a locked/manual identity here.
	if boundTMDBID == nil && task.RecognitionOverrideTMDBID == nil && !task.IdentityLocked && task.ScrapeTMDBID != nil && (task.ScrapeMediaType == "movie" || task.ScrapeMediaType == "tv") {
		boundTMDBID = cloneInt64(task.ScrapeTMDBID)
		boundMediaType = task.ScrapeMediaType
		boundSeason = cloneInt(task.ScrapeSeason)
		boundEpisode = cloneInt(task.ScrapeEpisode)
		boundSource = mediaIdentitySourceAutomatic
		boundStatus = task.IdentityStatus
		if boundStatus != mediaIdentityStatusVerified && boundStatus != mediaIdentityStatusProvisional {
			boundStatus = mediaIdentityStatusProvisional
		}
	}
	if boundTMDBID != nil && boundMediaType != "" {
		if client == nil {
			return result, appError(mediaRecognitionCredentialMissing, classificationFallbackMessage(mediaRecognitionCredentialMissing), nil)
		}
		language, _ := w.service.downloadRecognitionLocale(task)
		verified, verifyErr := client.GetByID(ctx, boundMediaType, *boundTMDBID, language)
		if verifyErr != nil {
			return result, appError(tmdb.ErrorCode(verifyErr), "TMDB 媒体身份验证失败", nil)
		}
		metadata := classificationMetadataForMatch(verified)
		classified := classification.Classify(metadata, rules)
		result.Title = verified.Title
		result.MediaType = verified.MediaType
		result.Category = classified.CategoryName
		result.TMDBID = cloneInt64(&verified.ID)
		result.Confidence = cloneFloat64(&verified.Confidence)
		result.Year = cloneInt(verified.ReleaseYear)
		result.Season = boundSeason
		result.Episode = boundEpisode
		if verified.MediaType == "tv" && result.Episode == nil && completedManifestVideoCount(manifest) == 1 {
			for _, file := range manifest.Files {
				if isVideoFile(file.RelativePath) {
					result.Season, result.Episode = transferEpisodeFacts(task, strings.ReplaceAll(file.RelativePath, "\\", "/"), 1)
					break
				}
			}
		}
		// A persisted override is not a fuzzy match: GetByID has just re-fetched
		// and validated the authoritative identity. Require a complete verified
		// projection instead of applying the automatic-ranking threshold again.
		result.Confident = verified.ID == *boundTMDBID && verified.MediaType == boundMediaType && strings.TrimSpace(result.Title) != "" && strings.TrimSpace(result.Category) != "" && result.Confidence != nil
		result.IdentitySource = boundSource
		result.IdentityStatus = boundStatus
		if !result.Confident {
			return result, appError(mediaRecognitionLowConfidence, "TMDB 媒体身份验证结果不完整", nil)
		}
		return result, nil
	}
	files := make([]recognitionSourceFile, 0, len(manifest.Files))
	for _, file := range manifest.Files {
		files = append(files, recognitionSourceFile{RelativePath: file.RelativePath, Size: file.Size})
	}
	language, region := w.service.downloadRecognitionLocale(task)
	recognized := recognizeMedia(ctx, client, MediaRecognitionRequest{PackageName: manifest.Name, Files: files, SourceKind: mediarecognition.SourceDownload, MediaTypeHint: task.ScrapeMediaType, YearHint: task.ScrapeYear, BuiltinPackCodes: packCodes, RecognitionRules: recognitionRules, Classification: rules, Language: language, Region: region, AIAssist: w.service.aiRecognition})
	result.Title, result.MediaType, result.Category = recognized.Title, recognized.MediaType, recognized.CategoryName
	result.TMDBID, result.Confidence, result.Year = recognized.TMDBID, recognized.Confidence, recognized.ReleaseYear
	result.Season, result.Episode = cloneInt(recognized.SeasonHint), cloneInt(recognized.EpisodeHint)
	result.IdentityStatus = recognized.IdentityStatus
	result.IdentitySource = recognized.IdentitySource
	result.Confident = recognized.Status == mediaRecognitionStatusMatched && recognized.MatchedRuleID != nil && recognized.CategoryName != ""
	if recognized.ErrorCode != "" {
		return result, appError(recognized.ErrorCode, classificationFallbackMessage(recognized.ErrorCode), nil)
	}
	return result, nil
}

func (w *DownloadWorker) persistScrape(task *models.DownloadTask, match scrapeMatch, status string, files int) error {
	return w.persistScrapeIdentity(task, *task, match, status, files)
}

// identityTask may differ only for a proven legacy Follow lock correction.
// task retains the observed database identity until its compare-and-swap wins.
func (w *DownloadWorker) persistScrapeIdentity(task *models.DownloadTask, identityTask models.DownloadTask, match scrapeMatch, status string, files int) error {
	updates := map[string]any{"scrape_status": status, "scrape_title": safeLabel(match.Title, 256), "scrape_media_type": safeLabel(match.MediaType, 16), "scrape_category": safeLabel(match.Category, 128), "scrape_tmdb_id": match.TMDBID, "scrape_confidence": match.Confidence, "scrape_year": match.Year, "scrape_season": match.Season, "scrape_episode": match.Episode, "manifest_file_count": files, "last_error_code": "", "last_error_message": "", "updated_at": time.Now().UTC()}
	identitySource := firstNonEmpty(match.IdentitySource, mediaIdentitySourceAutomatic)
	identityStatus := firstNonEmpty(match.IdentityStatus, mediaIdentityStatusVerified)
	identityLocked := identityTask.IdentityLocked
	if identityTask.IdentitySource == "" && identityTask.RecognitionOverrideTMDBID != nil {
		// Pre-versioned manual overrides retain their historical meaning. A
		// versioned direct/automatic identity never derives a lock from this ID.
		identityLocked = true
	}
	if identityLocked {
		identitySource = firstNonEmpty(identityTask.IdentitySource, firstNonEmpty(match.IdentitySource, mediaIdentitySourceManual))
		identityStatus = mediaIdentityStatusVerified
	} else if match.TMDBID == nil {
		identitySource, identityStatus = mediaIdentitySourceLocalProvisional, mediaIdentityStatusLocalProvisional
	}
	revision := task.IdentityRevision
	if revision == 0 {
		revision = 1
	}
	manifest, _, _ := completedDownloadManifest(task.CompletedManifestJSON)
	if status == "completed_verified" {
		if selected, err := selectDownloadPackageManifest(manifest, match.MediaType); err == nil {
			manifest = selected
		}
	}
	_, snapshotJSON, snapshotErr := buildDownloadIdentitySnapshot(*task, match, manifest, identitySource, identityStatus, identityLocked, revision)
	if snapshotErr != nil {
		return snapshotErr
	}
	updates["identity_source"], updates["identity_status"], updates["identity_locked"] = identitySource, identityStatus, identityLocked
	updates["identity_revision"], updates["identity_snapshot_json"] = revision, snapshotJSON
	active, err := w.persistDownloadIdentity(task, identityTask, updates)
	if err != nil {
		return err
	}
	if !active {
		return errDownloadIdentityChanged
	}
	task.ScrapeStatus = status
	task.ScrapeTitle = safeLabel(match.Title, 256)
	task.ScrapeMediaType = safeLabel(match.MediaType, 16)
	task.ScrapeCategory = safeLabel(match.Category, 128)
	task.ScrapeTMDBID = match.TMDBID
	task.ScrapeConfidence = match.Confidence
	task.ScrapeYear = match.Year
	task.ScrapeSeason = match.Season
	task.ScrapeEpisode = match.Episode
	task.ManifestFileCount = files
	task.IdentitySource, task.IdentityStatus, task.IdentityLocked, task.IdentityRevision, task.IdentitySnapshotJSON = identitySource, identityStatus, identityLocked, revision, snapshotJSON
	task.LastErrorCode = ""
	task.LastErrorMessage = ""
	return nil
}

func (w *DownloadWorker) routeCategory(ctx context.Context, task *models.DownloadTask, client downloadpkg.MetadataClient, savePath, category, scrapeStatus, errorCode, errorMessage string) error {
	if task.BTSelectionGroupID != "" {
		// A shared source workspace cannot be relocated by any one reference's
		// target library/profile. Classification remains per reference.
		if !providerPathsEqual(task.StagingAbsolutePath, savePath) {
			return downloadpkg.Error("downloader_selection_group_workspace_conflict", false, nil)
		}
		if err := client.Resume(ctx, task.ProviderTaskID); err != nil {
			return err
		}
		active, err := w.updateActiveTask(task, map[string]any{"phase": models.DownloadTaskStatusDownloading, "scrape_status": scrapeStatus, "scrape_category": category, "staging_category": ".", "last_error_code": safeLabel(errorCode, 96), "last_error_message": safeLabel(errorMessage, 512), "updated_at": time.Now().UTC()})
		if !active && err == nil {
			return context.Canceled
		}
		task.ScrapeStatus = scrapeStatus
		task.ScrapeCategory = category
		task.StagingCategory = "."
		return err
	}
	category = strings.Join(strings.Fields(category), " ")
	if category == "" || len([]rune(category)) > 128 || strings.ContainsAny(category, `/\\:\r\n`) {
		return downloadpkg.Error("downloader_category_invalid", false, nil)
	}
	snapshot := strings.TrimSpace(task.StagingAbsolutePath)
	if snapshot == "" || !providerPathsEqual(snapshot, savePath) {
		return downloadpkg.Error("downloader_category_outside_staging", false, nil)
	}
	// The task snapshot, rather than the mutable global setting or a provider
	// category default, is the sole filesystem authority for this task.
	stagingPath := filepath.Clean(snapshot)
	categoryPath := filepath.Join(stagingPath, category)
	relative, err := filepath.Rel(stagingPath, filepath.Clean(categoryPath))
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) || filepath.IsAbs(relative) {
		return downloadpkg.Error("downloader_category_outside_staging", false, err)
	}
	if info, statErr := os.Lstat(categoryPath); statErr == nil {
		if !info.IsDir() {
			return downloadpkg.Error("downloader_category_outside_staging", false, nil)
		}
		resolved, resolveErr := medialibrary.ResolveRoot(stagingPath, "/"+category)
		if resolveErr != nil || !providerPathsEqual(resolved, categoryPath) {
			return downloadpkg.Error("downloader_category_outside_staging", false, resolveErr)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return downloadpkg.Error("downloader_category_outside_staging", false, statErr)
	}
	categories, err := client.Categories(ctx)
	if err != nil {
		return err
	}
	found := false
	for _, existing := range categories {
		if !strings.EqualFold(existing.Name, category) {
			continue
		}
		found = true
		if existing.SavePath == "" || !providerPathsEqual(existing.SavePath, categoryPath) {
			if err := client.UpdateCategory(ctx, existing.Name, categoryPath); err != nil {
				return err
			}
		}
		break
	}
	if !found {
		if err := client.EnsureCategory(ctx, category, categoryPath); err != nil {
			return err
		}
	}
	// qBittorrent can return HTTP success while an old or incompatible API
	// ignores the mutation. Re-read provider state and keep the immutable task
	// staging snapshot as the only accepted boundary before setLocation.
	categories, err = client.Categories(ctx)
	if err != nil {
		return err
	}
	verified := false
	for _, existing := range categories {
		if strings.EqualFold(existing.Name, category) && providerPathsEqual(existing.SavePath, categoryPath) {
			verified = true
			break
		}
	}
	if !verified {
		return downloadpkg.Error("downloader_category_outside_staging", false, nil)
	}
	if err := client.SetCategory(ctx, task.ProviderTaskID, category, categoryPath); err != nil {
		return err
	}
	if err := client.Resume(ctx, task.ProviderTaskID); err != nil {
		return err
	}
	active, err := w.updateActiveTask(task, map[string]any{"phase": models.DownloadTaskStatusDownloading, "scrape_status": scrapeStatus, "scrape_category": category, "staging_category": category, "last_error_code": safeLabel(errorCode, 96), "last_error_message": safeLabel(errorMessage, 512), "updated_at": time.Now().UTC()})
	if err != nil {
		return err
	}
	if !active {
		return context.Canceled
	}
	task.ScrapeStatus, task.ScrapeCategory, task.StagingCategory, task.Phase = scrapeStatus, category, category, models.DownloadTaskStatusDownloading
	return nil
}

func classificationFallbackCode(err error, match scrapeMatch) string {
	if err != nil {
		code := ErrorCode(err)
		if code != "INTERNAL_ERROR" {
			return code
		}
	}
	if match.TMDBID != nil && !match.Confident {
		return "tmdb_low_confidence"
	}
	return tmdb.ErrorNoMatch
}

func classificationFallbackMessage(code string) string {
	switch code {
	case "tmdb_credential_unavailable", CodeTMDBTokenInvalid:
		return "已自动归入未识别：TMDB 未配置"
	case tmdb.ErrorAuthFailed:
		return "已自动归入未识别：TMDB 凭据认证失败"
	case tmdb.ErrorNetworkUnavailable:
		return "已自动归入未识别：TMDB 网络不可用"
	case tmdb.ErrorNoMatch:
		return "已自动归入未识别：TMDB 无匹配结果"
	case "tmdb_low_confidence":
		return "已自动归入未识别：匹配置信度不足"
	case tmdb.ErrorInvalidRequest:
		return "已自动归入未识别：标题无法识别"
	default:
		return "已自动归入未识别：TMDB 响应不可用"
	}
}

func providerPathsEqual(left, right string) bool {
	leftKind, leftPath, leftOK := normalizeProviderPath(left)
	rightKind, rightPath, rightOK := normalizeProviderPath(right)
	if !leftOK || !rightOK || leftKind != rightKind {
		return false
	}
	if leftKind == "windows" {
		return strings.EqualFold(leftPath, rightPath)
	}
	return leftPath == rightPath
}

func normalizeProviderPath(value string) (string, string, bool) {
	value = strings.TrimSpace(strings.ReplaceAll(value, "\\", "/"))
	if value == "" || strings.ContainsAny(value, "\x00\r\n") {
		return "", "", false
	}
	kind := "unix"
	if len(value) >= 3 && ((value[0] >= 'a' && value[0] <= 'z') || (value[0] >= 'A' && value[0] <= 'Z')) && value[1] == ':' && value[2] == '/' {
		kind = "windows"
	} else if strings.HasPrefix(value, "//") {
		kind = "windows"
	} else if !strings.HasPrefix(value, "/") {
		return "", "", false
	}
	cleaned := path.Clean(value)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", "", false
	}
	return kind, strings.TrimSuffix(cleaned, "/"), true
}

func (w *DownloadWorker) verifyCompleted(ctx context.Context, task *models.DownloadTask, manifest downloadpkg.Manifest) (downloadpkg.Manifest, error) {
	if err := w.validateSelectedShareManifest(*task, manifest); err != nil {
		return downloadpkg.Manifest{}, err
	}
	identityTask, identityErr := completedDownloadIdentity(w.service.db.WithContext(ctx), *task, manifest)
	if identityErr != nil {
		return downloadpkg.Manifest{}, identityErr
	}
	match, err := w.classify(ctx, identityTask, manifest)
	if errors.Is(err, errDownloadIdentityInvalid) {
		return downloadpkg.Manifest{}, err
	}
	if err != nil || !match.Confident {
		if identityTask.IdentityLocked != task.IdentityLocked {
			reason := "metadata_incomplete"
			if err != nil {
				reason = "metadata_unavailable"
			}
			return downloadpkg.Manifest{}, invalidDownloadIdentityReason("exact_id", reason)
		}
		code := classificationFallbackCode(err, match)
		if persistErr := w.persistScrape(task, match, "completed_unrecognized", len(manifest.Files)); persistErr != nil {
			return downloadpkg.Manifest{}, appError("download_state_persist_failed", "完成后刮削结果保存失败", persistErr)
		}
		message := downloadFailureMessage(CodeTransferMediaUnrecognized, false)
		switch code {
		case tmdb.ErrorNetworkUnavailable, CodeTMDBUnavailable, tmdb.ErrorNoMatch, tmdb.ErrorAuthFailed, mediaRecognitionCredentialMissing, CodeTMDBTokenInvalid, mediaRecognitionLowConfidence:
			message = downloadFailureMessage(code, false)
		}
		w.recordDownload(ctx, *task, "download.manifest_unrecognized", "verify", "failed", message, map[string]any{"reason": code, "total_count": len(manifest.Files)})
		return downloadpkg.Manifest{}, appError(CodeTransferMediaUnrecognized, message, err)
	}
	selected, err := selectDownloadPackageManifest(manifest, match.MediaType)
	if err != nil {
		if identityTask.IdentityLocked != task.IdentityLocked {
			return downloadpkg.Manifest{}, invalidDownloadIdentityReason("package_select", "selected_package_invalid")
		}
		status := "completed_unrecognized"
		if errors.Is(err, errPackageEpisodeUnrecognized) {
			status = "completed_verified"
		}
		if persistErr := w.persistScrape(task, match, status, len(manifest.Files)); persistErr != nil {
			return downloadpkg.Manifest{}, appError("download_state_persist_failed", "完成后刮削结果保存失败", persistErr)
		}
		if errors.Is(err, errPackageEpisodeUnrecognized) {
			return downloadpkg.Manifest{}, appError(CodeTransferEpisodeUnrecognized, "媒体身份已确认，但没有识别出可入库的剧集集号；来源文件已保留", nil)
		}
		return downloadpkg.Manifest{}, appError(CodeTransferMediaUnrecognized, "下载已完成，但没有找到可信主媒体，未自动入库", nil)
	}
	if err := w.persistScrapeIdentity(task, identityTask, match, "completed_verified", len(selected.Files)); err != nil {
		if errors.Is(err, errDownloadIdentityInvalid) || errors.Is(err, errDownloadIdentityChanged) {
			return downloadpkg.Manifest{}, err
		}
		return downloadpkg.Manifest{}, appError("download_state_persist_failed", "完成后刮削结果保存失败", err)
	}
	w.recordDownload(ctx, *task, "download.manifest_verified", "verify", "confirmed", fmt.Sprintf("下载包识别为 %s；完整清单 %d 项，选择可入库媒体及附属文件 %d 项，排除 %d 项；尚未执行移动或重命名", serverlog.BusinessDisplayName(match.Title), len(manifest.Files), len(selected.Files), len(manifest.Files)-len(selected.Files)), map[string]any{"title": match.Title, "media_type": match.MediaType, "total_count": len(manifest.Files), "selected_count": len(selected.Files), "rejected_count": len(manifest.Files) - len(selected.Files)})
	return selected, nil
}

func (w *DownloadWorker) Interrupt(ctx context.Context, job ClaimedJob, action string) error {
	var task models.DownloadTask
	if err := w.service.db.First(&task, "job_id = ?", job.Job.ID).Error; err != nil {
		return err
	}
	if task.ProviderType == models.DownloaderTypePluginHTTP && w.service.pluginDownloads != nil {
		return w.service.pluginDownloads.Interrupt(ctx, job, action)
	}
	if action != "cancel" && task.LastErrorCode == downloadCancellationPending || task.OfflineStopPending {
		return appError(CodeQueueStateConflict, "原云端操作正在取消收尾", nil)
	}
	if task.ProviderTaskID == "" {
		if action == "cancel" && (downloadSubmissionUnconfirmed(task) || downloadPreparationNeedsControl(task) || task.LastErrorCode == downloadCancellationPending) {
			return w.service.db.Transaction(func(tx *gorm.DB) error {
				var fresh models.Job
				if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&fresh, "id = ?", job.Job.ID).Error; err != nil {
					return err
				}
				if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&task, "job_id = ?", fresh.ID).Error; err != nil {
					return err
				}
				return savePendingDownloadControlTx(tx, &task, &fresh, false, task.OwnerID, time.Now().UTC())
			})
		}
		if downloadSubmissionUnconfirmed(task) {
			return pendingDownloadSubmissionControl()
		}
		updates := map[string]any{"phase": map[string]string{"pause": models.DownloadTaskStatusPaused, "cancel": models.DownloadTaskStatusCancelled}[action], "updated_at": time.Now().UTC()}
		if action == "cancel" {
			updates["last_error_code"], updates["last_error_message"], updates["scrape_status"] = "", "", ""
		}
		// Submission may enter after the read above. Never overwrite that new
		// state (or a newly returned identity) with a false local cancellation.
		changed := w.service.db.Model(&task).Where("provider_task_id = ? AND phase = ?", "", task.Phase).Updates(updates)
		err := changed.Error
		if err == nil && changed.RowsAffected == 0 {
			return pendingDownloadSubmissionControl()
		}
		if err == nil {
			serverlog.OperationDownloadTask.Event(w.service.log.Info()).Str("task_id", task.ID).Str("action", action).Msg(serverlog.OperationDownloadTask.Message("控制操作已完成"))
		}
		return err
	}
	if task.DownloaderID == nil {
		return appError(CodeDownloaderUnavailable, "下载器配置已不存在", nil)
	}
	_, client, err := w.service.downloader.client(*task.DownloaderID)
	if err != nil {
		return err
	}
	switch action {
	case "pause":
		pauser, ok := client.(downloadpkg.Pauser)
		if !ok {
			err = downloadpkg.Error("downloader_pause_unsupported", false, nil)
			break
		}
		err = pauser.Pause(ctx, task.ProviderTaskID)
		if err == nil {
			err = w.service.db.Model(&task).Updates(map[string]any{"phase": models.DownloadTaskStatusPaused, "updated_at": time.Now().UTC()}).Error
		}
	case "cancel":
		err = client.Cancel(ctx, task.ProviderTaskID, false)
		if err == nil || providerTaskMissing(err) {
			now := time.Now().UTC()
			err = w.service.db.Transaction(func(tx *gorm.DB) error {
				if updateErr := tx.Model(&task).Updates(map[string]any{"phase": models.DownloadTaskStatusCancelled, "last_error_code": "", "last_error_message": "", "finished_at": now, "updated_at": now}).Error; updateErr != nil {
					return updateErr
				}
				return syncFailedFollowClaims(tx, task.ID, now)
			})
		}
	default:
		err = appError(CodeInvalidRequest, "未知下载控制操作", nil)
	}
	if err == nil {
		serverlog.OperationDownloadTask.Event(w.service.log.Info()).Str("task_id", task.ID).Str("action", action).Msg(serverlog.OperationDownloadTask.Message("下载器控制操作已完成"))
	} else {
		serverlog.OperationDownloadTask.Event(w.service.log.Warn()).Str("task_id", task.ID).Str("action", action).Str("error_code", ErrorCode(err)).Msg(serverlog.OperationDownloadTask.Message("下载器控制操作失败"))
	}
	return err
}

func (w *DownloadWorker) load(ctx context.Context, job ClaimedJob) (models.DownloadTask, models.Downloader, downloadpkg.Client, downloadpkg.Source, string, error) {
	var payload downloadJobPayload
	if err := json.Unmarshal([]byte(job.Job.PayloadJSON), &payload); err != nil || payload.DownloadTaskID == "" {
		return models.DownloadTask{}, models.Downloader{}, nil, downloadpkg.Source{}, "", appError(CodeInvalidRequest, "下载任务参数无效", err)
	}
	var task models.DownloadTask
	if err := w.service.db.First(&task, "id = ?", payload.DownloadTaskID).Error; err != nil {
		return task, models.Downloader{}, nil, downloadpkg.Source{}, "", err
	}
	if task.DownloaderID == nil {
		return task, models.Downloader{}, nil, downloadpkg.Source{}, "", appError(CodeDownloaderUnavailable, "下载器配置已不存在", nil)
	}
	record, client, savePath, err := w.taskDownloaderClient(ctx, &task)
	if err != nil {
		return task, record, nil, downloadpkg.Source{}, "", err
	}
	plaintext, err := w.service.credentials.Decrypt(downloadSourcePurpose(task.ID), task.SourceCiphertext)
	if err != nil {
		return task, record, nil, downloadpkg.Source{}, "", err
	}
	var source downloadSourceEnvelope
	if err := json.Unmarshal([]byte(plaintext), &source); err != nil {
		return task, record, nil, downloadpkg.Source{}, "", err
	}
	if err := validateStoredContentSelection(source); err != nil {
		return task, record, nil, downloadpkg.Source{}, "", err
	}
	executable := offlineSource(source, task)
	if err := downloadpkg.BindOfflineRequired(client, executable.OfflineRequired); err != nil {
		return task, record, nil, executable, savePath, err
	}
	return task, record, client, executable, savePath, nil
}

func (w *DownloadWorker) taskDownloaderClient(ctx context.Context, task *models.DownloadTask) (models.Downloader, downloadpkg.Client, string, error) {
	var record models.Downloader
	if task == nil || task.DownloaderID == nil {
		return record, nil, "", appError(CodeDownloaderUnavailable, "下载器配置已不存在", nil)
	}
	if err := w.service.db.WithContext(ctx).First(&record, "id = ?", *task.DownloaderID).Error; err != nil {
		return record, nil, "", downloaderNotFound(err)
	}
	if !record.Enabled {
		return record, nil, "", appError(CodeDownloaderUnavailable, "下载器已停用", nil)
	}
	if err := w.service.prepareBTSelectionWorkspace(ctx, *task, record); err != nil {
		return record, nil, "", err
	}
	savePath, err := w.service.settings.ResolveSnapshot(ctx, record.Type, task.StagingAbsolutePath, task.StagingStorageID, task.StagingRelativePath)
	if err != nil {
		return record, nil, "", err
	}
	if task.StagingAbsolutePath == "" && savePath != "" {
		// Legacy tasks snapshot a Storage plus provider-relative path. Once that
		// immutable pair has been resolved and root-constrained, promote the
		// canonical result in memory so the strict routing boundary below remains
		// identical for legacy and current tasks. Do not persist from a worker read.
		task.StagingAbsolutePath = savePath
	}
	client, err := w.service.downloader.clientForTask(ctx, record, *task, savePath)
	if err != nil {
		return record, nil, "", err
	}
	return record, client, savePath, nil
}

// updateActiveTask is the worker-side cancellation barrier. Pipeline cancel
// persists DownloadTask.phase=cancelled before interrupting in-process workers,
// so every later worker write that could advance or decorate the task must be
// conditional on that terminal fact still being absent.
func (w *DownloadWorker) updateActiveTask(task *models.DownloadTask, updates map[string]any) (bool, error) {
	result := w.service.db.Model(&models.DownloadTask{}).
		Where("id = ? AND phase <> ?", task.ID, models.DownloadTaskStatusCancelled).
		Updates(updates)
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected == 1, nil
}

// persistSubmittedTask retains the provider identity if cancellation wins
// while Submit is in flight, but never advances a cancelled task back to an
// active phase. The caller must then remove that late provider task.
func (w *DownloadWorker) persistSubmittedTask(task *models.DownloadTask, phase, providerStatus string) (bool, error) {
	now := time.Now().UTC()
	active, err := w.updateActiveTask(task, map[string]any{"provider_task_id": task.ProviderTaskID, "phase": phase, "provider_status": providerStatus, "updated_at": now})
	if err != nil || active {
		if active {
			task.Phase, task.ProviderStatus = phase, providerStatus
		}
		return active, err
	}
	return false, w.service.db.Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&models.DownloadTask{}).
			Where("id = ? AND job_id = ? AND phase = ? AND (provider_task_id = '' OR provider_task_id = ?)", task.ID, task.JobID, models.DownloadTaskStatusCancelled, task.ProviderTaskID).
			Updates(map[string]any{"provider_task_id": task.ProviderTaskID, "provider_status": providerStatus, "updated_at": now})
		if result.Error != nil || result.RowsAffected == 0 {
			return result.Error
		}
		return restoreDownloadCapacityTx(tx, *task, now)
	})
}

func (w *DownloadWorker) cancelLateSubmittedProvider(ctx context.Context, task *models.DownloadTask, client downloadpkg.Client) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lateSubmissionCancelTimeout)
	defer cancel()
	err := client.Cancel(cleanupCtx, task.ProviderTaskID, false)
	if err == nil || providerTaskMissing(err) {
		serverlog.OperationDownloadTask.Event(w.service.log.Info()).Str("task_id", task.ID).Msg(serverlog.OperationDownloadTask.Message("已移除取消竞态中迟到的下载器任务并保留文件"))
		return w.service.settlePendingDownloadControl(*task)
	}
	now := time.Now().UTC()
	persistErr := w.service.db.Model(&models.DownloadTask{}).
		Where("id = ? AND phase = ?", task.ID, models.DownloadTaskStatusCancelled).
		Updates(map[string]any{
			"last_error_code":    downloadCancellationPending,
			"last_error_message": downloadCancellationMessage,
			"updated_at":         now,
		}).Error
	serverlog.OperationDownloadTask.Event(w.service.log.Warn()).Str("task_id", task.ID).Str("error_code", "downloader_control_failed").Msg(serverlog.OperationDownloadTask.Message("取消竞态中的下载器任务移除失败"))
	if persistErr != nil {
		return appError("download_state_persist_failed", "下载器任务取消失败且诊断状态保存失败", persistErr)
	}
	return appError(CodeDownloaderUnavailable, "下载器任务取消失败，请重试删除该下载记录", nil)
}

// Retry the sampled state, not the provider operation. Every attempt rechecks
// cancellation and the exact queue lease in the same write transaction.
func (w *DownloadWorker) persistTrackedTelemetry(ctx context.Context, job ClaimedJob, task *models.DownloadTask, provider downloadpkg.Task) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if err = ctx.Err(); err != nil {
			return err
		}
		err = w.persistTelemetryContext(ctx, task, provider, &job)
		if err == nil || !database.IsTransientWriteError(err) || attempt == 2 {
			return err
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}

func (w *DownloadWorker) telemetryPersistenceFailure(task models.DownloadTask, durableProviderID string, err error) WorkerResult {
	class := database.ErrorClass(err)
	result := WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载进度保存失败，已停止本次跟踪；下载器中的任务未被取消，请检查数据库状态后重试跟踪"}
	if database.IsTransientWriteError(err) && isEstablishedProviderTask(durableProviderID) {
		next := time.Now().UTC().Add(10 * time.Second)
		result.RetryAt = &next
		result.ErrorCode = "download_tracking_persist_wait"
		result.ErrorMessage = "数据库暂时忙碌，将自动恢复原下载任务的进度跟踪；不会重新提交下载"
	}
	downloadOperation(task.ProviderType, task.SourceOrigin).Event(w.service.log.Warn()).Str("task_id", task.ID).Str("error_code", result.ErrorCode).Str("database_error_class", class).Bool("tracking_retry", result.RetryAt != nil).Msg("下载进度保存失败；下载器任务保留，未重复提交")
	return result
}

func (w *DownloadWorker) persistTelemetry(task *models.DownloadTask, provider downloadpkg.Task) error {
	return w.persistTelemetryContext(context.Background(), task, provider, nil)
}

func (w *DownloadWorker) persistTelemetryContext(ctx context.Context, task *models.DownloadTask, provider downloadpkg.Task, claim *ClaimedJob) error {
	now := time.Now().UTC()
	clearTerminalError := !provider.Failed && (task.Phase == models.DownloadTaskStatusFailed || recoverableDownloadTelemetryError(task.LastErrorCode))
	phase := models.DownloadTaskStatusDownloading
	if provider.Completed {
		phase = models.DownloadTaskStatusVerifying
	} else if provider.Failed {
		phase = models.DownloadTaskStatusFailed
	}
	updates := map[string]any{"provider_task_id": task.ProviderTaskID, "provider_output_id": safeLabel(provider.OutputItemID, 128), "provider_status": safeLabel(provider.Status, 64), "phase": phase, "progress": provider.Progress, "bytes_completed": provider.BytesCompleted, "bytes_total": provider.BytesTotal, "download_speed": provider.DownloadSpeed, "upload_speed": provider.UploadSpeed, "eta_seconds": provider.ETASeconds, "last_sampled_at": now, "updated_at": now}
	if clearTerminalError {
		updates["last_error_code"], updates["last_error_message"], updates["finished_at"] = "", "", nil
	}
	err := w.service.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if claim != nil {
			if claim.Job.ID != task.JobID {
				return appError(CodeQueueLeaseInvalid, "任务租约已失效", nil)
			}
			if _, err := w.service.queue.verifyLease(tx, task.JobID, claim.LeaseToken); err != nil {
				return err
			}
		}
		result := tx.Model(&models.DownloadTask{}).
			Where("id = ? AND phase <> ?", task.ID, models.DownloadTaskStatusCancelled).
			Updates(updates)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return context.Canceled
		}
		if provider.Failed {
			return nil
		}
		return tx.Model(&models.Job{}).
			Where("id = ? AND status = ? AND (last_error_code <> '' OR last_error_message <> '' OR finished_at IS NOT NULL)", task.JobID, models.JobStatusRunning).
			Updates(map[string]any{
				"last_error_code":    "",
				"last_error_message": "",
				"finished_at":        nil,
				"updated_at":         now,
			}).Error
	})
	if err != nil {
		return err
	}
	task.Phase, task.ProviderStatus, task.ProviderOutputID, task.LastSampledAt = phase, provider.Status, provider.OutputItemID, &now
	if clearTerminalError {
		task.LastErrorCode, task.LastErrorMessage, task.FinishedAt = "", "", nil
	}
	return nil
}

func recoverableDownloadTelemetryError(code string) bool {
	switch code {
	case "downloader_unavailable", "downloader_rate_limited", "downloader_submission_unconfirmed", "downloader_task_not_found", "downloader_category_update_failed":
		return true
	default:
		return false
	}
}

func (w *DownloadWorker) failure(task models.DownloadTask, err error) WorkerResult {
	if errors.Is(err, errDownloadIdentityChanged) {
		// A newer correction or cancellation owns the task now. Do not decorate
		// that revision with this retired worker's failure.
		return WorkerResult{}
	}
	code, retryable := downloadpkg.ErrorInfo(err)
	var applicationError *AppError
	if errors.As(err, &applicationError) {
		code, retryable = ErrorCode(err), false
	}
	if code == "node_execution_control_upgrade_required" || code == "offline_clock_unknown" {
		next := w.service.queue.clock.Now().Add(time.Minute)
		return WorkerResult{RetryAt: &next, ErrorCode: code, ErrorMessage: ErrorMessage(err)}
	}
	if retryable {
		return w.failureRetryable(task, err)
	}
	message := downloadFailureDescription(err, code, false)
	var identityFailure *downloadIdentityFailure
	if errors.As(err, &identityFailure) || (applicationError != nil && code == CodeTransferMediaUnrecognized) {
		message = ErrorMessage(err)
	}
	if errors.Is(err, errDownloadIdentityInvalid) {
		active, persistErr := w.markDownloadIdentityFailure(task, code, message)
		if persistErr != nil {
			return WorkerResult{ErrorCode: "download_state_persist_failed", ErrorMessage: "下载完成后的识别结果保存失败，请重试"}
		}
		if !active {
			return WorkerResult{}
		}
	} else {
		_ = w.markFailure(task, code, message, true)
	}
	operation := downloadOperation(task.ProviderType, task.SourceOrigin)
	event := operation.Event(w.service.log.Error()).Str("task_id", task.ID).Str("error_code", code)
	if identityFailure != nil {
		event.Str("identity_stage", identityFailure.Stage).Str("identity_reason", identityFailure.Reason)
	}
	event = downloadFailureDiagnosticEvent(event, err)
	event.Msg(operation.Message("执行失败"))
	return WorkerResult{ErrorCode: code, ErrorMessage: message}
}

func (w *DownloadWorker) failureRetryable(task models.DownloadTask, err error) WorkerResult {
	code, _ := downloadpkg.ErrorInfo(err)
	message := downloadFailureDescription(err, code, true)
	_ = w.markFailure(task, code, message, false)
	next := time.Now().UTC().Add(10 * time.Second)
	if unconfirmedDownloadCode(code) {
		next = time.Now().UTC().Add(time.Minute)
	}
	if task.OfflineReadyAt == nil && task.OfflineDeadlineAt != nil && task.OfflineDeadlineAt.Before(next) {
		next = *task.OfflineDeadlineAt
	}
	operation := downloadOperation(task.ProviderType, task.SourceOrigin)
	event := operation.Event(w.service.log.Warn()).Str("task_id", task.ID).Str("error_code", code).Time("retry_at", next)
	downloadFailureDiagnosticEvent(event, err).Msg(operation.Message("暂时失败，已安排自动重试"))
	return WorkerResult{RetryAt: &next, ErrorCode: code, ErrorMessage: message}
}

func downloadFailureDiagnosticEvent(event *zerolog.Event, err error) *zerolog.Event {
	if diagnostic, ok := downloadpkg.FailureDiagnosticFromError(err); ok {
		event.Str("download_stage", diagnostic.Stage)
		if diagnostic.Timeout {
			event.Bool("request_timeout", true)
		}
		if diagnostic.Canceled {
			event.Bool("request_canceled", true)
		}
		if diagnostic.ProviderCode != "" {
			event.Str("provider_error_code", diagnostic.ProviderCode)
		}
		if diagnostic.ProviderOperation != "" {
			event.Str("provider_operation", diagnostic.ProviderOperation)
		}
		if diagnostic.ProviderHTTPStatus != 0 {
			event.Int("provider_http_status", diagnostic.ProviderHTTPStatus)
		}
		if diagnostic.ProviderErrno != 0 {
			event.Int("provider_errno", diagnostic.ProviderErrno)
		}
		if diagnostic.ProviderResponseKind != "" {
			event.Str("provider_response_kind", diagnostic.ProviderResponseKind)
		}
	}
	return event
}

func downloadFailureDescription(err error, code string, retryable bool) string {
	message := downloadFailureMessage(code, retryable)
	diagnostic, ok := downloadpkg.FailureDiagnosticFromError(err)
	if !ok {
		return message
	}
	label := ""
	switch diagnostic.Stage {
	case downloadpkg.FailureTargetValidation:
		label = "验证目标目录"
	case downloadpkg.FailureTaskDirectory:
		label = "准备任务目录"
	case downloadpkg.FailureOfflineSubmission:
		label = "提交或核对原离线任务"
	case downloadpkg.FailureSelectionSubmission:
		label = "提交或核对原精准选集任务"
	case downloadpkg.FailurePreparation:
		label = "准备下载"
	case downloadpkg.FailureSeedUpload:
		label = "上传种子文件"
	case downloadpkg.FailureShareReceive:
		label = "接收分享文件"
	}
	if diagnostic.Timeout {
		message = "请求超时；" + message
	} else if diagnostic.Canceled {
		message = "请求已取消；" + message
	}
	if diagnostic.ProviderCode != "" {
		message += "（提供方错误码：" + diagnostic.ProviderCode + "）"
	}
	if diagnostic.ProviderOperation != "" {
		label := map[string]string{"submit": "提交响应", "reconcile": "原任务核对", "cancel": "取消响应", "share_receive": "转存响应"}[diagnostic.ProviderOperation]
		message += "；" + label
	}
	if diagnostic.ProviderHTTPStatus != 0 {
		message += fmt.Sprintf("，HTTP %d", diagnostic.ProviderHTTPStatus)
	}
	if diagnostic.ProviderErrno != 0 {
		message += fmt.Sprintf("，提供方编号 %d", diagnostic.ProviderErrno)
	}
	if diagnostic.ProviderResponseKind != "" {
		message += "，" + map[string]string{"http_error": "HTTP 返回失败", "provider_error": "提供方返回失败", "invalid_response": "响应格式无效", "read_error": "响应读取失败", "response_too_large": "响应超出限制"}[diagnostic.ProviderResponseKind]
	}
	return "下载在“" + label + "”阶段未完成：" + message
}

// transferEnqueueFailure keeps transfer-domain failures out of the downloader
// error mapper. A safe AppError is already classified by TransferService and
// must remain terminal with its original code; only an unclassified database
// or queue failure is retried as transfer_enqueue_failed.
func (w *DownloadWorker) transferEnqueueFailure(task models.DownloadTask, err error) WorkerResult {
	var applicationError *AppError
	if errors.As(err, &applicationError) {
		if applicationError.Code == CodeTransferMediaUnrecognized {
			if active, updateErr := w.updateActiveTask(&task, map[string]any{"scrape_status": "completed_unrecognized", "updated_at": time.Now().UTC()}); updateErr == nil && active {
				task.ScrapeStatus = "completed_unrecognized"
			}
		}
		_ = w.markFailure(task, applicationError.Code, applicationError.Message, true)
		downloadOperation(task.ProviderType, task.SourceOrigin).Event(w.service.log.Error()).Str("task_id", task.ID).Str("error_code", applicationError.Code).Msg(serverlog.OperationDownloadClassification.Message("入库任务创建失败"))
		return WorkerResult{ErrorCode: applicationError.Code, ErrorMessage: applicationError.Message}
	}
	const code = "transfer_enqueue_failed"
	const message = "入库任务创建暂时失败，将自动重试"
	next := time.Now().UTC().Add(10 * time.Second)
	_ = w.markFailure(task, code, message, false)
	downloadOperation(task.ProviderType, task.SourceOrigin).Event(w.service.log.Warn()).Str("task_id", task.ID).Str("error_code", code).Time("retry_at", next).Msg(serverlog.OperationDownloadClassification.Message("入库任务创建暂时失败，已安排自动重试"))
	return WorkerResult{RetryAt: &next, ErrorCode: code, ErrorMessage: message}
}

func downloadFailureMessage(code string, retryable bool) string {
	switch code {
	case nodeprotocol.ErrorPathMappingInvalid:
		return "原下载文件尚未通过节点目录核对，请检查节点可读挂载与任务分类目录。修复后继续核对原文件并入库"
	case nodeprotocol.ErrorCompletionUpgradeRequired:
		return "原下载已完成，当前节点尚不支持本任务所需的分类目录文件导出。请升级该节点后继续核对并入库"
	case nodeprotocol.ErrorExportPreparing:
		return "原下载已完成，节点正在校验文件并准备导出，将继续核对原任务"

	case "downloader_share_result_unknown":
		return "云端转存结果尚未确认，正在核对原任务输出；不会重复提交转存"
	case quark.CodePending:
		return "夸克已接收操作，正在核对原任务输出；不会重复提交转存"
	case "downloader_submit_unknown":
		return "云端提交结果尚未确认，已保留原操作凭证；请核对原任务，不要重新转存"
	case "downloader_selection_result_unknown":
		return "精准选集提交结果尚未确认，已保留原操作凭证；仅核对原任务，不重复提交"
	case "downloader_submission_unconfirmed":
		return "下载器尚未确认原提交结果，保留原任务等待核对，不能据此重新提交"
	case quark.CodeIdentity, quark.CodeProof:
		return "夸克授权与受管目录无法对应，请在连接管理中重新验证共同目录"
	case "quark_share_changed", "quark_share_selection_invalid":
		return "夸克分享内容已变化，原选择无法安全转存，请重新预览"
	case quark.CodeIncomplete, quark.CodeInvalid:
		return "夸克返回的目录或文件信息不完整，已停止本次处理"
	case "downloader_share_expired", "node_source_share_expired":
		return "115 分享已过期、失效或被取消，请更换有效分享后重新入库"
	case "downloader_share_password_invalid", "node_source_share_password_invalid":
		return "115 分享提取码有误，请核对原帖后重新搜索"
	case "downloader_auth_failed":
		return "下载器认证已失效，请更新连接凭据后重试"
	case "downloader_rate_limited":
		if retryable {
			return "下载器请求受到限速，任务将延后重试"
		}
		return "下载器请求受到限速，本次重试已结束"
	case "downloader_preparation_failed":
		if retryable {
			return "下载准备失败，尚未提交离线下载；将有限次重试准备步骤"
		}
		return "下载准备失败，尚未提交离线下载；请检查错误后重试"
	case "downloader_unavailable":
		if retryable {
			return "下载器暂时不可用，任务将按原状态自动重试"
		}
		return "下载器请求未取得可用结果，请检查连接和下载器状态"
	case "downloader_source_invalid", "downloader_source_unsupported":
		return "下载器拒绝了下载链接，请检查链接后重试"
	case "downloader_selection_identity_required":
		return "此来源尚未确认资源身份，下载器暂不能安全接收；请先由软件解析文件内容，再重新提交"
	case "downloader_storage_unavailable":
		return "下载目标目录不存在或已移动，请重新选择目录"
	case "downloader_quota_exhausted":
		return "115 离线下载配额已耗尽，请检查账号权益后重试"
	case "downloader_task_exists":
		return "115 已存在相同资源的任务，无法安全接管；请先检查原任务的归属和状态"
	case "downloader_response_invalid":
		return "下载器返回了无法识别的响应，请重新测试连接"
	case "downloader_category_update_unsupported":
		return "当前 qBittorrent 版本不支持更新分类目录，请升级后重试"
	case "downloader_category_update_failed":
		if retryable {
			return "qBittorrent 分类目录更新暂时失败，任务将自动重试"
		}
		return "qBittorrent 分类目录更新失败，请重新测试下载器连接"
	case "downloader_category_outside_staging":
		return "qBittorrent 分类目录与该任务的暂存目录不一致，已阻止下载"
	case CodeTransferMediaUnrecognized:
		return "下载已完成，但媒体未识别，未自动入库；请修正识别条件后重试"
	case CodeTransferEpisodeUnrecognized:
		return "媒体身份已确认，但没有识别出可入库的剧集集号；来源文件已保留"
	case "download_state_persist_failed":
		return "下载完成后的识别结果保存失败，请重试"
	case "download_completion_manifest_invalid":
		return "下载已完成，但保存的文件清单无效，未执行入库"
	case "download_completion_manifest_unavailable":
		return "下载已完成，但暂时无法取得文件清单"
	case tmdb.ErrorNetworkUnavailable:
		return "下载已完成，但 TMDB 网络暂时不可用，媒体身份复核未完成；请稍后重试原任务，原文件已保留"
	case CodeTMDBUnavailable:
		return "下载已完成，但媒体元数据暂不可用，身份复核未完成；请检查元数据设置与原文件清单后重试，原文件已保留"
	case tmdb.ErrorNoMatch:
		return "下载已完成，但 TMDB 没有找到可确认的媒体身份，未自动入库；请核对识别条件，原文件和任务已保留"
	case tmdb.ErrorAuthFailed, mediaRecognitionCredentialMissing, CodeTMDBTokenInvalid:
		return "下载已完成，但 TMDB 凭据不可用，媒体身份复核未完成；请检查元数据设置，原文件已保留"
	case mediaRecognitionLowConfidence:
		return "下载已完成，但媒体身份匹配置信度不足，未自动入库；请核对识别条件，原文件已保留"
	}
	if retryable {
		return "下载器暂时不可用，任务将自动重试"
	}
	return "下载任务执行失败"
}

func downloadOperation(providerType, sourceOrigin string) serverlog.Operation {
	if providerType == models.DownloaderTypeQuarkShare {
		return serverlog.OperationQuarkShareIngest
	}
	if sourceOrigin == models.DownloadSourceOriginShare || sourceOrigin == models.DownloadSourceOriginProviderIngest {
		return serverlog.OperationPan115ShareIngest
	}
	if providerType == models.DownloaderTypePan115Offline {
		return serverlog.OperationPan115OfflineDownload
	}
	return serverlog.OperationDownloadTask
}

// Queue owns retry exhaustion, so its terminal decision must finalize the
// domain projection in the same transaction rather than leave it submitting.
func finalizeFailedDownloadTx(tx *gorm.DB, job models.Job, code, message string, now time.Time) error {
	if job.JobType != "download" {
		return nil
	}
	var task models.DownloadTask
	if err := tx.First(&task, "job_id = ?", job.ID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	}
	if task.Phase == models.DownloadTaskStatusCancelled || task.Phase == models.DownloadTaskStatusCompleted {
		return nil
	}
	if err := tx.Model(&task).Updates(map[string]any{
		"phase": models.DownloadTaskStatusFailed, "last_error_code": code,
		"last_error_message": message, "finished_at": now, "updated_at": now,
	}).Error; err != nil {
		return err
	}
	// A definite rejection of a local share receive is not a live native
	// download. Finish its slot in the same transaction as the failed Job;
	// established provider/output/native evidence keeps its original owner.
	preparationEnded := code == "downloader_preparation_failed" ||
		code == "downloader_share_expired" && task.ProviderType == models.DownloaderTypePan115Offline &&
			task.SourceOrigin == models.DownloadSourceOriginShare && task.OfflineKind == "" &&
			normalizeExecutionLocation(task.ExecutionLocation) == models.NodeLocationServer
	if preparationEnded && downloadPreparationCandidate(task) {
		if err := releaseDownloadCapacityTx(tx, task, now); err != nil {
			return err
		}
		return syncFailedFollowClaims(tx, task.ID, now)
	}
	return nil
}

func terminalDownloadFailureMessage(code, message string) string {
	// Reconstruct finite public wording from the error contract. Detailed
	// provider stage/HTTP/errno evidence remains in the execution log.
	switch code {
	case "downloader_unavailable", "downloader_rate_limited", "downloader_preparation_failed", "downloader_category_update_failed":
		return downloadFailureMessage(code, false)
	default:
		return message
	}
}

func (w *DownloadWorker) markFailure(task models.DownloadTask, code, message string, finished bool) error {
	now := time.Now().UTC()
	updates := map[string]any{"last_error_code": safeLabel(code, 96), "last_error_message": message, "updated_at": now}
	if finished {
		updates["phase"], updates["finished_at"] = models.DownloadTaskStatusFailed, now
	}
	return w.service.db.Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&task).Where("phase <> ?", models.DownloadTaskStatusCancelled).Updates(updates)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return nil
		}
		if finished {
			var current models.DownloadTask
			if err := tx.First(&current, "id = ?", task.ID).Error; err != nil {
				return err
			}
			if !downloadCompletionPending(current) {
				return syncFailedFollowClaims(tx, task.ID, now)
			}
		}
		return nil
	})
}

func (w *DownloadWorker) pipelineCancelled(taskID string) bool {
	var count int64
	return w.service.db.Model(&models.DownloadTask{}).Where("id = ? AND phase = ?", taskID, models.DownloadTaskStatusCancelled).Count(&count).Error == nil && count == 1
}

func syncFailedFollowClaims(tx *gorm.DB, downloadTaskID string, now time.Time) error {
	return tx.Model(&models.FollowEpisodeClaim{}).
		Where("download_task_id = ?", downloadTaskID).
		Updates(map[string]any{"state": "failed", "download_task_id": nil, "updated_at": now}).Error
}

// Enforce the original user scope again at the provider-to-import boundary.
func (w *DownloadWorker) validateSelectedShareManifest(task models.DownloadTask, manifest downloadpkg.Manifest) error {
	if task.SourceOrigin != models.DownloadSourceOriginShare {
		return nil
	}
	raw, err := w.service.credentials.Decrypt(downloadSourcePurpose(task.ID), task.SourceCiphertext)
	if err != nil {
		return err
	}
	var source downloadSourceEnvelope
	if err := json.Unmarshal([]byte(raw), &source); err != nil {
		return err
	}
	if source.ShareSelection == nil {
		return nil
	}
	selection := source.ShareSelection
	invalid := func() error {
		return appError("download_share_selection_mismatch", "实际文件与所选分享内容不一致，已停止入库，请核对任务目录", nil)
	}
	if selection.Validate() != nil || !manifest.Complete || len(manifest.Files) != len(selection.Files) {
		return invalid()
	}
	expected := map[string]int64{}
	for _, file := range selection.Files {
		expected[file.RelativePath] = file.Size
	}
	for _, file := range manifest.Files {
		size, ok := expected[file.RelativePath]
		if !ok || size != file.Size {
			return invalid()
		}
		delete(expected, file.RelativePath)
	}
	if len(expected) != 0 {
		return invalid()
	}
	return nil
}
