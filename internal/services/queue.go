package services

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/authz"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/nodeprotocol"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	CodeQueueOrderConflict      = "queue_order_conflict"
	CodeQueueStateConflict      = "queue_state_conflict"
	CodeQueueLeaseInvalid       = "queue_lease_invalid"
	CodeQueueActionStale        = "queue_action_stale"
	CodeQueueActionInvalid      = "queue_action_invalid"
	CodeQueuePolicyConflict     = "queue_policy_conflict"
	CodeQueueWorkerUnavailable  = "queue_worker_unavailable"
	codeQueueWorkerLeaseExpired = "worker_lease_expired"
)

type Clock interface{ Now() time.Time }
type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

type QueueService struct {
	db                    *gorm.DB
	audit                 *AuditService
	clock                 Clock
	notify                chan struct{}
	interrupt             func(string, string)
	interruptAcknowledged func(string, string) error
	retryAccepted         func(*gorm.DB, models.Job, time.Time) error
	retryReplacement      func(*gorm.DB, models.Job, time.Time) (*models.Job, error)
	events                *QueueEventHub
	writeAdmission        *CatalogWriteAdmission
}

func (s *QueueService) SetWriteAdmission(admission *CatalogWriteAdmission) {
	s.writeAdmission = admission
}

func (s *QueueService) SetInterrupt(fn func(string, string)) { s.interrupt = fn }
func (s *QueueService) SetInterruptAcknowledged(fn func(string, string) error) {
	s.interruptAcknowledged = fn
}
func (s *QueueService) SetRetryAccepted(fn func(*gorm.DB, models.Job, time.Time) error) {
	s.retryAccepted = fn
}
func (s *QueueService) SetRetryReplacement(fn func(*gorm.DB, models.Job, time.Time) (*models.Job, error)) {
	s.retryReplacement = fn
}
func (s *QueueService) SetEventHub(hub *QueueEventHub) { s.events = hub }
func (s *QueueService) publish(job models.Job, eventType string) {
	if s.events == nil {
		return
	}
	if eventType != "job.deleted" && job.JobType == "download" {
		// Promotion/worker completion can hold a snapshot taken before Remove.
		// Re-read the visibility tombstone so a delayed event cannot revive it.
		var current models.Job
		if err := s.db.Select("id", "history_cleared_at").First(&current, "id = ?", job.ID).Error; err != nil || current.HistoryClearedAt != nil {
			return
		}
	}
	if job.HistoryClearedAt == nil || eventType == "job.deleted" {
		s.events.Publish(JobEvent{Type: eventType, JobID: job.ID, JobType: job.JobType, OwnerID: job.OwnerID, Status: job.Status, At: s.clock.Now()})
	}
}

// interruptLocally stops in-process worker execution after a domain service
// has already persisted a cancellation. It never invokes a provider control
// method; provider tasks and files remain untouched.
func (s *QueueService) interruptLocally(jobIDs []string) {
	for _, id := range jobIDs {
		if s.interrupt != nil {
			s.interrupt(id, "cancel_pipeline")
		}
	}
	s.wake()
}

func NewQueueService(db *gorm.DB, audit *AuditService) *QueueService {
	return &QueueService{db: db, audit: audit, clock: realClock{}, notify: make(chan struct{}, 1)}
}

func (s *QueueService) SetClock(clock Clock) {
	if clock != nil {
		s.clock = clock
	}
}
func (s *QueueService) Wakeups() <-chan struct{} { return s.notify }
func (s *QueueService) wake() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

type EnqueueJobInput struct {
	OwnerID       uint
	System        bool
	JobType       string
	Priority      int
	DisplayName   string
	Provider      string
	ResourceKey   string
	CoalescingKey string
	Payload       any
}

func (s *QueueService) Enqueue(input EnqueueJobInput) (JobDTO, error) {
	return s.EnqueueWith(input, nil)
}

// EnqueueWith atomically creates a Job and a domain record. The callback must
// perform database work only; wakeups/events are emitted after commit.
func (s *QueueService) EnqueueWith(input EnqueueJobInput, after func(*gorm.DB, models.Job) error) (JobDTO, error) {
	return s.enqueueWith(input, after, false)
}

// EnqueueLatestWith is for a latest-state convergence job. Unlike ordinary
// EnqueueWith coalescing, a newer request replaces the private payload and the
// callback updates its domain projection in the same transaction. A running
// worker still finishes under its claimed generation; Complete requeues it
// when the Job generation advanced meanwhile.
func (s *QueueService) EnqueueLatestWith(input EnqueueJobInput, after func(*gorm.DB, models.Job) error) (JobDTO, error) {
	if strings.TrimSpace(input.CoalescingKey) == "" {
		return JobDTO{}, appError(CodeInvalidRequest, "合并任务缺少合并键", nil)
	}
	return s.enqueueWith(input, after, true)
}

func (s *QueueService) enqueueWith(input EnqueueJobInput, after func(*gorm.DB, models.Job) error, updateCoalesced bool) (JobDTO, error) {
	input.JobType = strings.ToLower(strings.TrimSpace(input.JobType))
	input.DisplayName = strings.TrimSpace(input.DisplayName)
	if (!input.System && input.OwnerID == 0) || (input.System && input.OwnerID != 0) || input.JobType == "" || input.DisplayName == "" || len(input.DisplayName) > 256 {
		return JobDTO{}, appError(CodeInvalidRequest, "任务信息无效", nil)
	}
	payload, err := json.Marshal(input.Payload)
	if err != nil || len(payload) > 64*1024 {
		return JobDTO{}, appError(CodeInvalidRequest, "任务参数无效", err)
	}
	if string(payload) == "null" {
		payload = []byte("{}")
	}
	if err := validatePrivateState(payload); err != nil {
		return JobDTO{}, err
	}
	now := s.clock.Now()
	var job models.Job
	err = s.db.Transaction(func(tx *gorm.DB) error {
		if input.CoalescingKey != "" {
			err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("job_type = ? AND resource_key = ? AND coalescing_key = ? AND status IN ?", input.JobType, input.ResourceKey, input.CoalescingKey, activeJobStatuses()).First(&job).Error
			if err == nil {
				job.Generation++
				job.Revision++
				job.UpdatedAt = now
				updates := map[string]any{"generation": job.Generation, "revision": job.Revision, "history_cleared_at": nil, "updated_at": now}
				if updateCoalesced {
					job.PayloadJSON = string(payload)
					updates["payload_json"] = job.PayloadJSON
				}
				if err := tx.Model(&job).Updates(updates).Error; err != nil {
					return err
				}
				if updateCoalesced && after != nil {
					return after(tx, job)
				}
				return nil
			}
			if err != gorm.ErrRecordNotFound {
				return err
			}
		}
		var maxPosition int64
		if err := tx.Model(&models.Job{}).Where("job_type = ? AND priority = ?", input.JobType, input.Priority).Select("COALESCE(MAX(lane_position), 0)").Scan(&maxPosition).Error; err != nil {
			return err
		}
		kind := "user"
		var owner *uint
		if input.System {
			kind = "system"
		} else {
			value := input.OwnerID
			owner = &value
		}
		job = models.Job{ID: uuid.NewString(), OwnerID: owner, CreatedByKind: kind, JobType: input.JobType, Priority: input.Priority, LanePosition: maxPosition + 1000, Revision: 1, Status: models.JobStatusQueued, DisplayName: input.DisplayName, Provider: safeLabel(input.Provider, 64), ResourceKey: safeLabel(input.ResourceKey, 256), CoalescingKey: safeLabel(input.CoalescingKey, 256), Generation: 1, PayloadJSON: string(payload), CheckpointJSON: "{}", CreatedAt: now, UpdatedAt: now}
		if err := tx.Create(&job).Error; err != nil {
			return err
		}
		if err := recordJobEvent(tx, job.ID, "created", "", models.JobStatusQueued, owner, "", now); err != nil {
			return err
		}
		if after != nil {
			return after(tx, job)
		}
		return nil
	})
	if err != nil {
		return JobDTO{}, err
	}
	s.wake()
	s.publish(job, "job.created")
	return s.toDTO(job, nil), nil
}

func activeJobStatuses() []string {
	return []string{models.JobStatusQueued, models.JobStatusRunning, models.JobStatusWaitingUserAction, models.JobStatusRetryWait, models.JobStatusPaused}
}
func safeLabel(value string, max int) string {
	value = strings.TrimSpace(value)
	if len(value) > max {
		value = value[:max]
	}
	return value
}

func validatePublicText(value string) error {
	if strings.ContainsAny(value, "\r\n\x00") {
		return appError(CodeInvalidRequest, "公开任务文本包含控制字符", nil)
	}
	return validatePrivateState([]byte(`{"value":` + strconv.Quote(value) + `}`))
}

func recordJobEvent(tx *gorm.DB, jobID, eventType, fromStatus, toStatus string, actorID *uint, safeCode string, now time.Time) error {
	return tx.Create(&models.JobStatusEvent{JobID: jobID, EventType: eventType, FromStatus: fromStatus, ToStatus: toStatus, ActorID: actorID, SafeCode: safeLabel(safeCode, 96), CreatedAt: now}).Error
}

var forbiddenPrivateKeys = []string{"authorization", "cookie", "password", "passwd", "secret", "token", "api_key", "apikey", "passkey", "credential", "absolute_path", "local_path", "signed_url"}
var windowsAbsolutePath = regexp.MustCompile(`^[A-Za-z]:[\\/]`)

func validatePrivateState(raw []byte) error {
	var value any
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return appError(CodeInvalidRequest, "任务私有状态不是有效 JSON", err)
	}
	if _, ok := value.(map[string]any); !ok {
		return appError(CodeInvalidRequest, "任务私有状态必须是对象", nil)
	}
	var walk func(any) error
	walk = func(current any) error {
		switch typed := current.(type) {
		case map[string]any:
			for key, child := range typed {
				normalized := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(key), "-", "_"))
				for _, forbidden := range forbiddenPrivateKeys {
					if normalized == forbidden || strings.HasSuffix(normalized, "_"+forbidden) {
						return appError(CodeInvalidRequest, "任务私有状态包含禁止字段", nil)
					}
				}
				if err := walk(child); err != nil {
					return err
				}
			}
		case []any:
			for _, child := range typed {
				if err := walk(child); err != nil {
					return err
				}
			}
		case string:
			if filepath.IsAbs(typed) || strings.HasPrefix(typed, "/") || windowsAbsolutePath.MatchString(typed) || strings.HasPrefix(typed, `\\`) || strings.HasPrefix(typed, "//") {
				return appError(CodeInvalidRequest, "任务私有状态包含绝对路径", nil)
			}
			if parsed, err := url.Parse(typed); err == nil && parsed.IsAbs() {
				for key := range parsed.Query() {
					normalized := strings.ToLower(key)
					if strings.Contains(normalized, "token") || strings.Contains(normalized, "sign") || strings.Contains(normalized, "key") || strings.Contains(normalized, "auth") {
						return appError(CodeInvalidRequest, "任务私有状态包含签名 URL", nil)
					}
				}
			}
		}
		return nil
	}
	return walk(value)
}

type ActionRequestDTO struct {
	Version    uint64            `json:"version"`
	ActionType string            `json:"action_type"`
	Prompt     string            `json:"prompt"`
	Options    []string          `json:"options"`
	Preview    map[string]string `json:"preview"`
	ExpiresAt  *time.Time        `json:"expires_at"`
}

type JobDTO struct {
	ID                    string            `json:"id"`
	OwnerID               *uint             `json:"owner_id"`
	CreatedByKind         string            `json:"created_by_kind"`
	JobType               string            `json:"job_type"`
	Purpose               string            `json:"purpose,omitempty"`
	Priority              int               `json:"priority"`
	LanePosition          int64             `json:"lane_position"`
	LaneRank              *int              `json:"lane_rank"`
	Revision              uint64            `json:"revision"`
	Status                string            `json:"status"`
	DisplayName           string            `json:"display_name"`
	Provider              string            `json:"provider"`
	ResourceKey           string            `json:"resource_key"`
	Progress              *float64          `json:"progress"`
	ProcessedItems        *int64            `json:"processed_items"`
	TotalItems            *int64            `json:"total_items"`
	Speed                 *float64          `json:"speed"`
	ETASeconds            *int64            `json:"eta_seconds"`
	LastErrorCode         string            `json:"last_error_code"`
	LastErrorMessage      string            `json:"last_error_message"`
	WaitReason            *JobWaitReasonDTO `json:"wait_reason,omitempty"`
	NextAttemptAt         *time.Time        `json:"next_attempt_at"`
	CancellationRequested bool              `json:"cancellation_requested"`
	InterruptPending      string            `json:"interrupt_pending"`
	AttemptCount          int               `json:"attempt_count"`
	CreatedAt             time.Time         `json:"created_at"`
	UpdatedAt             time.Time         `json:"updated_at"`
	StartedAt             *time.Time        `json:"started_at"`
	FinishedAt            *time.Time        `json:"finished_at"`
	Action                *ActionRequestDTO `json:"action_request"`
}

func (s *QueueService) toDTO(job models.Job, action *models.JobActionRequest) JobDTO {
	if job.JobType == "transfer" {
		job.LastErrorMessage = transferFailureReason(job.LastErrorCode, job.LastErrorMessage)
	}
	dto := JobDTO{ID: job.ID, OwnerID: job.OwnerID, CreatedByKind: job.CreatedByKind, JobType: job.JobType, Priority: job.Priority, LanePosition: job.LanePosition, Revision: job.Revision, Status: job.Status, DisplayName: job.DisplayName, Provider: job.Provider, ResourceKey: job.ResourceKey, Progress: job.Progress, ProcessedItems: job.ProcessedItems, TotalItems: job.TotalItems, Speed: job.Speed, ETASeconds: job.ETASeconds, LastErrorCode: job.LastErrorCode, LastErrorMessage: job.LastErrorMessage, NextAttemptAt: job.NextAttemptAt, CancellationRequested: job.CancellationAsked, InterruptPending: job.InterruptStatus, AttemptCount: job.AttemptCount, CreatedAt: job.CreatedAt, UpdatedAt: job.UpdatedAt, StartedAt: job.StartedAt, FinishedAt: job.FinishedAt}
	if action != nil && action.Response == "" {
		var options []string
		_ = json.Unmarshal([]byte(action.OptionsJSON), &options)
		var preview map[string]string
		_ = json.Unmarshal([]byte(action.PreviewJSON), &preview)
		dto.Action = &ActionRequestDTO{Version: action.Version, ActionType: action.ActionType, Prompt: action.Prompt, Options: options, Preview: preview, ExpiresAt: action.ExpiresAt}
	}
	return dto
}

type JobListFilter struct {
	Status      string
	JobType     string
	Provider    string
	Priority    *int
	OwnerID     *uint
	CreatedFrom *time.Time
	CreatedTo   *time.Time
	Page        int
	PageSize    int

	excludedJobType string
}
type JobPage struct {
	List     []JobDTO `json:"list"`
	Total    int64    `json:"total"`
	Page     int      `json:"page"`
	PageSize int      `json:"page_size"`
}

func (s *QueueService) canRead(actor Actor, ownerID *uint) bool {
	return actor.Can(authz.PermissionJobsReadAll) || (ownerID != nil && actor.Can(authz.PermissionJobsReadOwn) && actor.User.ID == *ownerID)
}
func (s *QueueService) canControl(actor Actor, ownerID *uint) bool {
	return actor.Can(authz.PermissionJobsControlAll) || (ownerID != nil && actor.Can(authz.PermissionJobsControlOwn) && actor.User.ID == *ownerID)
}

func (s *QueueService) List(actor Actor, filter JobListFilter) (JobPage, error) {
	query, err := readableJobsQuery(s.db, actor)
	if err != nil {
		return JobPage{}, err
	}
	if filter.Page < 1 {
		filter.Page = 1
	}
	if filter.PageSize < 1 {
		filter.PageSize = 50
	}
	if filter.PageSize > 200 {
		filter.PageSize = 200
	}
	if filter.OwnerID != nil {
		query = query.Where("owner_id = ?", *filter.OwnerID)
	}
	if filter.Status != "" {
		query = query.Where("status = ?", filter.Status)
	}
	if filter.JobType != "" {
		query = query.Where("job_type = ?", filter.JobType)
	}
	if filter.excludedJobType != "" {
		query = query.Where("job_type <> ?", filter.excludedJobType)
	}
	if filter.Provider != "" {
		query = query.Where("provider = ?", filter.Provider)
	}
	if filter.Priority != nil {
		query = query.Where("priority = ?", *filter.Priority)
	}
	if filter.CreatedFrom != nil {
		query = query.Where("created_at >= ?", *filter.CreatedFrom)
	}
	if filter.CreatedTo != nil {
		query = query.Where("created_at <= ?", *filter.CreatedTo)
	}
	var total int64
	if err := query.Count(&total).Error; err != nil {
		return JobPage{}, err
	}
	var jobs []models.Job
	if err := query.Order("created_at DESC, id DESC").Offset((filter.Page - 1) * filter.PageSize).Limit(filter.PageSize).Find(&jobs).Error; err != nil {
		return JobPage{}, err
	}
	list := make([]JobDTO, 0, len(jobs))
	for _, job := range jobs {
		list = append(list, s.toDTO(job, nil))
	}
	if err := s.projectJobWaitReasons(actor, jobs, list); err != nil {
		return JobPage{}, err
	}
	if err := s.projectJobResourceAccess(actor, jobs, list); err != nil {
		return JobPage{}, err
	}
	return JobPage{List: list, Total: total, Page: filter.Page, PageSize: filter.PageSize}, nil
}

func (s *QueueService) Get(actor Actor, id string) (JobDTO, error) {
	var job models.Job
	if err := s.db.First(&job, "id = ? AND history_cleared_at IS NULL", id).Error; err != nil {
		return JobDTO{}, queueNotFound(err)
	}
	if !s.canRead(actor, job.OwnerID) {
		return JobDTO{}, appError(CodePermissionDenied, "没有查看任务的权限", nil)
	}
	var action models.JobActionRequest
	var actionPtr *models.JobActionRequest
	if err := s.db.Where("job_id = ?", id).Order("version DESC").First(&action).Error; err == nil {
		actionPtr = &action
	} else if err != gorm.ErrRecordNotFound {
		return JobDTO{}, err
	}
	dtos := []JobDTO{s.toDTO(job, actionPtr)}
	if err := s.projectJobWaitReasons(actor, []models.Job{job}, dtos); err != nil {
		return JobDTO{}, err
	}
	if err := s.projectJobResourceAccess(actor, []models.Job{job}, dtos); err != nil {
		return JobDTO{}, err
	}
	return dtos[0], nil
}

func (s *QueueService) Attempts(actor Actor, id string) ([]models.JobAttempt, error) {
	var job models.Job
	if err := s.db.First(&job, "id = ? AND history_cleared_at IS NULL", id).Error; err != nil {
		return nil, queueNotFound(err)
	}
	if !s.canRead(actor, job.OwnerID) {
		return nil, appError(CodePermissionDenied, "没有查看任务的权限", nil)
	}
	var attempts []models.JobAttempt
	if err := s.db.Where("job_id = ?", id).Order("attempt_number DESC").Limit(200).Find(&attempts).Error; err != nil {
		return nil, err
	}
	if job.JobType == "transfer" {
		projectTransferAttemptErrors(attempts)
	}
	resources, err := jobResourceAccessRows(s.db, []models.Job{job})
	if err != nil {
		return nil, err
	}
	if !resources[job.ID].visible(actor) {
		for i := range attempts {
			attempts[i].SafeErrorMessage = ""
		}
	}
	return attempts, nil
}

func (s *QueueService) Timeline(actor Actor, id string) ([]models.JobStatusEvent, error) {
	var job models.Job
	if err := s.db.First(&job, "id = ? AND history_cleared_at IS NULL", id).Error; err != nil {
		return nil, queueNotFound(err)
	}
	if !s.canRead(actor, job.OwnerID) {
		return nil, appError(CodePermissionDenied, "没有查看任务的权限", nil)
	}
	var events []models.JobStatusEvent
	if err := s.db.Where("job_id = ?", id).Order("id DESC").Limit(200).Find(&events).Error; err != nil {
		return nil, err
	}
	for left, right := 0, len(events)-1; left < right; left, right = left+1, right-1 {
		events[left], events[right] = events[right], events[left]
	}
	return events, nil
}

// domainDetail returns the same allowlisted queue facts used by the task
// center after the calling domain service has already authorized its resource.
// It is intentionally package-private so HTTP handlers cannot bypass queue or
// domain authorization.
func (s *QueueService) domainDetail(id string) (JobDTO, []models.JobAttempt, []models.JobStatusEvent, error) {
	var job models.Job
	if err := s.db.First(&job, "id = ?", id).Error; err != nil {
		return JobDTO{}, nil, nil, queueNotFound(err)
	}
	var action models.JobActionRequest
	var actionPtr *models.JobActionRequest
	if err := s.db.Where("job_id = ?", id).Order("version DESC").First(&action).Error; err == nil {
		actionPtr = &action
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return JobDTO{}, nil, nil, err
	}
	attempts := make([]models.JobAttempt, 0)
	if err := s.db.Where("job_id = ?", id).Order("attempt_number DESC").Find(&attempts).Error; err != nil {
		return JobDTO{}, nil, nil, err
	}
	if job.JobType == "transfer" {
		projectTransferAttemptErrors(attempts)
	}
	timeline := make([]models.JobStatusEvent, 0)
	if err := s.db.Where("job_id = ?", id).Order("id").Find(&timeline).Error; err != nil {
		return JobDTO{}, nil, nil, err
	}
	return s.toDTO(job, actionPtr), attempts, timeline, nil
}

type LaneRevision struct {
	ID       string `json:"id"`
	Revision uint64 `json:"revision"`
}

func (s *QueueService) Reorder(actor Actor, jobType string, priority int, ordered []LaneRevision, request RequestContext) ([]JobDTO, error) {
	if !actor.Can(authz.PermissionJobsReorder) {
		return nil, appError(CodePermissionDenied, "没有调整任务顺序的权限", nil)
	}
	if len(ordered) == 0 {
		return nil, appError(CodeInvalidRequest, "任务顺序不能为空", nil)
	}
	seen := map[string]struct{}{}
	for _, item := range ordered {
		if item.ID == "" || item.Revision == 0 {
			return nil, appError(CodeInvalidRequest, "任务顺序版本无效", nil)
		}
		if _, ok := seen[item.ID]; ok {
			return nil, appError(CodeInvalidRequest, "任务顺序包含重复项", nil)
		}
		seen[item.ID] = struct{}{}
	}
	now := s.clock.Now()
	var jobs []models.Job
	err := s.db.Transaction(func(tx *gorm.DB) error {
		var laneCount int64
		if err := tx.Model(&models.Job{}).Where("job_type = ? AND priority = ? AND status = ? AND history_cleared_at IS NULL", jobType, priority, models.JobStatusQueued).Count(&laneCount).Error; err != nil {
			return err
		}
		if laneCount != int64(len(ordered)) {
			return appError(CodeQueueOrderConflict, "队列已变化，请刷新后重试", nil)
		}
		ids := make([]string, len(ordered))
		for i := range ordered {
			ids[i] = ordered[i].ID
		}
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id IN ?", ids).Find(&jobs).Error; err != nil {
			return err
		}
		if len(jobs) != len(ordered) {
			return appError(CodeQueueOrderConflict, "队列已变化，请刷新后重试", nil)
		}
		byID := map[string]models.Job{}
		for _, job := range jobs {
			byID[job.ID] = job
		}
		for i, item := range ordered {
			job := byID[item.ID]
			if job.Status != models.JobStatusQueued || job.JobType != jobType || job.Priority != priority || job.Revision != item.Revision {
				return appError(CodeQueueOrderConflict, "队列已变化，请刷新后重试", nil)
			}
			result := tx.Model(&models.Job{}).Where("id = ? AND revision = ? AND status = ?", job.ID, job.Revision, models.JobStatusQueued).Updates(map[string]any{"lane_position": int64(i+1) * 1000, "revision": job.Revision + 1, "updated_at": now})
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return appError(CodeQueueOrderConflict, "队列已变化，请刷新后重试", nil)
			}
		}
		return s.audit.Record(tx, &actor.User.ID, "jobs.reorder", "job_lane", fmt.Sprintf("%s:%d", jobType, priority), "success", map[string]any{"count": len(ordered)}, request)
	})
	if err != nil {
		return nil, err
	}
	for _, job := range jobs {
		s.publish(job, "job.order_changed")
	}
	return s.Lane(actor, jobType, priority)
}

func (s *QueueService) Lane(actor Actor, jobType string, priority int) ([]JobDTO, error) {
	if !actor.Can(authz.PermissionJobsReadAll) && !actor.Can(authz.PermissionJobsReadOwn) {
		return nil, appError(CodePermissionDenied, "没有查看任务的权限", nil)
	}
	q := s.db.Where("job_type = ? AND priority = ? AND status = ? AND history_cleared_at IS NULL", jobType, priority, models.JobStatusQueued)
	if !actor.Can(authz.PermissionJobsReadAll) {
		q = q.Where("owner_id = ?", actor.User.ID)
	}
	var jobs []models.Job
	if err := q.Order("lane_position, created_at, id").Find(&jobs).Error; err != nil {
		return nil, err
	}
	list := make([]JobDTO, 0, len(jobs))
	for i, job := range jobs {
		dto := s.toDTO(job, nil)
		rank := i + 1
		dto.LaneRank = &rank
		list = append(list, dto)
	}
	if err := s.projectJobResourceAccess(actor, jobs, list); err != nil {
		return nil, err
	}
	return list, nil
}

func (s *QueueService) Control(actor Actor, id, action string, request RequestContext) (JobDTO, error) {
	now := s.clock.Now()
	var job models.Job
	var replacementJob *models.Job
	interruptAfterCommit := false
	err := s.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&job, "id = ? AND history_cleared_at IS NULL", id).Error; err != nil {
			return queueNotFound(err)
		}
		if !s.canControl(actor, job.OwnerID) {
			return appError(CodePermissionDenied, "没有控制任务的权限", nil)
		}
		if _, pending, err := pendingDownloadControlTask(tx, job); err != nil {
			return err
		} else if pending && action != "cancel" {
			return appError(CodeQueueStateConflict, "原云端操作正在取消收尾，可移除记录并保留文件", nil)
		}
		from := job.Status
		if job.InterruptStatus != "" {
			return appError(CodeQueueStateConflict, "任务控制正在与下载器确认，请稍候", nil)
		}
		if action == "cancel" && job.JobType == "download" {
			var task models.DownloadTask
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&task, "job_id = ?", job.ID).Error; err != nil {
				return err
			}
			if downloadSubmissionUnconfirmed(task) || downloadPreparationNeedsControl(task) || task.LastErrorCode == downloadCancellationPending {
				if err := savePendingDownloadControlTx(tx, &task, &job, false, actor.User.ID, now); err != nil {
					return err
				}
				return s.audit.Record(tx, &actor.User.ID, "jobs.cancel", "job", job.ID, "success", map[string]any{"control_pending": true}, request)
			}
		}
		updates := map[string]any{"revision": job.Revision + 1, "updated_at": now}
		providerControl := (job.JobType == "download" || job.JobType == "seeding") && job.Provider != "" && job.Provider != models.DownloaderTypeFake
		switch action {
		case "pause":
			if from != models.JobStatusQueued && from != models.JobStatusRunning && from != models.JobStatusRetryWait {
				return appError(CodeQueueStateConflict, "当前任务不能暂停", nil)
			}
			if from == models.JobStatusRunning {
				interruptAfterCommit = true
				updates["status"] = models.JobStatusRunning
				updates["interrupt_status"] = models.JobStatusPaused
				updates["cancellation_asked"] = true
			} else if providerControl {
				updates["status"] = models.JobStatusQueued
				updates["interrupt_status"] = models.JobStatusPaused
				updates["cancellation_asked"] = true
				updates["next_attempt_at"] = nil
			} else {
				updates["status"] = models.JobStatusPaused
				releaseLease(updates)
			}
		case "resume":
			if from != models.JobStatusPaused {
				return appError(CodeQueueStateConflict, "当前任务不能恢复", nil)
			}
			updates["status"] = models.JobStatusQueued
			updates["next_attempt_at"] = nil
		case "cancel":
			if from == models.JobStatusCompleted || from == models.JobStatusCancelled {
				return appError(CodeQueueStateConflict, "当前任务不能取消", nil)
			}
			if from == models.JobStatusRunning {
				interruptAfterCommit = true
				updates["status"] = models.JobStatusRunning
				updates["interrupt_status"] = models.JobStatusCancelled
				updates["cancellation_asked"] = true
			} else if providerControl {
				updates["status"] = models.JobStatusQueued
				updates["interrupt_status"] = models.JobStatusCancelled
				updates["cancellation_asked"] = true
				updates["next_attempt_at"] = nil
				updates["finished_at"] = nil
			} else {
				updates["status"] = models.JobStatusCancelled
				updates["finished_at"] = now
				updates["cancellation_asked"] = true
				releaseLease(updates)
			}
		case "retry":
			if from != models.JobStatusFailed && !(from == models.JobStatusCancelled && job.JobType == "transfer") {
				return appError(CodeQueueStateConflict, "仅失败任务可以重试", nil)
			}
			if err := authorizeJobContinuationTx(tx, actor, job); err != nil {
				return err
			}
			if job.JobType == "transfer" {
				if err := prepareTransferRetryTx(tx, job, now); err != nil {
					return err
				}
				updates["cancellation_asked"] = false
			}
			if s.retryReplacement != nil {
				replacement, err := s.retryReplacement(tx, job, now)
				if err != nil {
					return err
				}
				if replacement != nil {
					// A proven non-acceptance is a new acquisition. Keep the
					// historical operation and its immutable receipt untouched.
					if err := recordJobEvent(tx, job.ID, "control.retry_replacement", from, from, &actor.User.ID, "", now); err != nil {
						return err
					}
					if err := s.audit.Record(tx, &actor.User.ID, "jobs.retry", "job", job.ID, "success", map[string]any{"from": from, "to": from, "replacement_job_id": replacement.ID}, request); err != nil {
						return err
					}
					replacementJob = replacement
					return nil
				}
			}
			updates["status"] = models.JobStatusQueued
			updates["next_attempt_at"] = nil
			updates["finished_at"] = nil
			updates["last_error_code"] = ""
			updates["last_error_message"] = ""
			updates["failure_retry_count"] = 0
			updates["history_cleared_at"] = nil
		default:
			return appError(CodeInvalidRequest, "未知任务操作", nil)
		}
		if err := tx.Model(&job).Updates(updates).Error; err != nil {
			return err
		}
		if err := finalizeTerminalNoIOCatalogJobTx(tx, job.ID); err != nil {
			return err
		}
		if action == "retry" && s.retryAccepted != nil {
			if err := s.retryAccepted(tx, job, now); err != nil {
				return err
			}
		}
		if action == "retry" {
			if err := restoreManagementHistoryForJobTx(tx, job.ID); err != nil {
				return err
			}
		}
		if providerControl && from != models.JobStatusRunning && (action == "pause" || action == "cancel") {
			checkpoint, checkpointErr := setProviderControlOrigin(job.CheckpointJSON, from)
			if checkpointErr != nil {
				return checkpointErr
			}
			if err := tx.Model(&job).Update("checkpoint_json", checkpoint).Error; err != nil {
				return err
			}
			job.CheckpointJSON = checkpoint
			if err := tx.Model(&models.JobActionRequest{}).Where("job_id = ? AND response = ''", job.ID).Updates(map[string]any{"response": "closed_by_control", "responded_by": actor.User.ID, "responded_at": now}).Error; err != nil {
				return err
			}
		}
		job.Revision++
		job.Status = updates["status"].(string)
		if action == "retry" {
			// Keep the in-memory post-commit snapshot consistent with the row that
			// Control just persisted; no later consumer should observe the old
			// terminal fields beside the new queued status.
			job.NextAttemptAt = nil
			job.FinishedAt = nil
			job.LastErrorCode = ""
			job.LastErrorMessage = ""
		}
		if pending, ok := updates["interrupt_status"].(string); ok {
			job.InterruptStatus = pending
		}
		if asked, ok := updates["cancellation_asked"].(bool); ok {
			job.CancellationAsked = asked
		}
		job.UpdatedAt = now
		if err := recordJobEvent(tx, job.ID, "control."+action, from, job.Status, &actor.User.ID, "", now); err != nil {
			return err
		}
		return s.audit.Record(tx, &actor.User.ID, "jobs."+action, "job", job.ID, "success", map[string]any{"from": from, "to": job.Status}, request)
	})
	if err != nil {
		return JobDTO{}, err
	}
	if interruptAfterCommit && s.interrupt != nil {
		s.interrupt(job.ID, action)
	}
	s.wake()
	if replacementJob != nil {
		s.publish(*replacementJob, "job.created")
		return s.Get(actor, replacementJob.ID)
	}
	s.publish(job, "job.status_changed")
	return s.Get(actor, id)
}

// RejectInterrupt clears a provider control intent when the external action
// failed. The worker keeps its lease and continues reconciliation.
func (s *QueueService) RejectInterrupt(id, token, action, code, message string) error {
	if err := validatePublicText(message); err != nil {
		message = "下载器未能执行任务控制操作"
	}
	expected := models.JobStatusPaused
	if action == "cancel" {
		expected = models.JobStatusCancelled
	}
	now := s.clock.Now()
	var job models.Job
	err := s.db.Transaction(func(tx *gorm.DB) error {
		var err error
		job, err = s.verifyLease(tx, id, token)
		if err != nil {
			return err
		}
		if job.Status != models.JobStatusRunning || job.InterruptStatus != expected {
			return nil
		}
		origin := providerControlOrigin(job.CheckpointJSON)
		updates := map[string]any{"interrupt_status": "", "cancellation_asked": false, "revision": job.Revision + 1, "last_error_code": safeLabel(code, 96), "last_error_message": safeLabel(message, 512), "checkpoint_json": clearProviderControlOrigin(job.CheckpointJSON), "updated_at": now}
		restored := origin == models.JobStatusPaused || origin == models.JobStatusFailed
		if restored {
			updates["status"] = origin
			if origin == models.JobStatusFailed {
				updates["finished_at"] = now
			}
			releaseLease(updates)
		}
		if err := tx.Model(&job).Updates(updates).Error; err != nil {
			return err
		}
		job.InterruptStatus, job.CancellationAsked, job.LastErrorCode, job.LastErrorMessage = "", false, safeLabel(code, 96), safeLabel(message, 512)
		if restored {
			job.Status = origin
			if err := closeAttempt(tx, job, origin, safeLabel(code, 96), safeLabel(message, 512), now); err != nil {
				return err
			}
		}
		job.Revision++
		return recordJobEvent(tx, id, "control."+action+".rejected", models.JobStatusRunning, job.Status, nil, safeLabel(code, 96), now)
	})
	if err == nil {
		s.publish(job, "job.status_changed")
	}
	return err
}

func (s *QueueService) AcknowledgeInterrupt(id, token string) error {
	now := s.clock.Now()
	action := ""
	err := s.db.Transaction(func(tx *gorm.DB) error {
		job, err := s.verifyLease(tx, id, token)
		if err != nil {
			return err
		}
		if job.InterruptStatus != models.JobStatusPaused && job.InterruptStatus != models.JobStatusCancelled {
			return nil
		}
		if job.InterruptStatus == models.JobStatusCancelled {
			action = "cancel"
		} else {
			action = "pause"
		}
		return s.acknowledgeInterruptTx(tx, job, now)
	})
	if err == nil && action != "" && s.interruptAcknowledged != nil {
		if hookErr := s.interruptAcknowledged(id, action); hookErr != nil {
			return hookErr
		}
	}
	if err == nil {
		var job models.Job
		if s.db.First(&job, "id = ?", id).Error == nil {
			s.publish(job, "job.status_changed")
		}
	}
	return err
}

func releaseLease(updates map[string]any) {
	updates["lease_token_hash"] = ""
	updates["lease_expires_at"] = nil
	updates["heartbeat_at"] = nil
}

func setProviderControlOrigin(raw, origin string) (string, error) {
	var checkpoint map[string]any
	if err := json.Unmarshal([]byte(raw), &checkpoint); err != nil {
		return "", fmt.Errorf("decode provider control checkpoint: %w", err)
	}
	if checkpoint == nil {
		checkpoint = map[string]any{}
	}
	checkpoint["provider_control"] = map[string]any{"origin_status": origin}
	encoded, err := json.Marshal(checkpoint)
	if err != nil || len(encoded) > 64*1024 {
		return "", appError(CodeInvalidRequest, "任务检查点无效", err)
	}
	if err := validatePrivateState(encoded); err != nil {
		return "", err
	}
	return string(encoded), nil
}

func providerControlOrigin(raw string) string {
	var checkpoint struct {
		ProviderControl struct {
			OriginStatus string `json:"origin_status"`
		} `json:"provider_control"`
	}
	if json.Unmarshal([]byte(raw), &checkpoint) != nil {
		return ""
	}
	return checkpoint.ProviderControl.OriginStatus
}

func clearProviderControlOrigin(raw string) string {
	var checkpoint map[string]any
	if json.Unmarshal([]byte(raw), &checkpoint) != nil || checkpoint == nil {
		return "{}"
	}
	delete(checkpoint, "provider_control")
	encoded, err := json.Marshal(checkpoint)
	if err != nil {
		return "{}"
	}
	return string(encoded)
}

func (s *QueueService) Respond(actor Actor, id string, version uint64, response string, request RequestContext) (JobDTO, error) {
	if !actor.Can(authz.PermissionJobsRespond) {
		return JobDTO{}, appError(CodePermissionDenied, "没有响应任务操作的权限", nil)
	}
	now := s.clock.Now()
	var job models.Job
	err := s.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&job, "id = ?", id).Error; err != nil {
			return queueNotFound(err)
		}
		if !s.canRead(actor, job.OwnerID) {
			return appError(CodePermissionDenied, "没有响应任务操作的权限", nil)
		}
		if job.Status != models.JobStatusWaitingUserAction {
			return appError(CodeQueueActionStale, "等待操作已变化，请刷新", nil)
		}
		var action models.JobActionRequest
		if err := tx.Where("job_id = ? AND version = ?", id, version).First(&action).Error; err != nil {
			return appError(CodeQueueActionStale, "等待操作已变化，请刷新", err)
		}
		if action.Response != "" {
			return appError(CodeQueueActionStale, "该操作已经响应", nil)
		}
		var options []string
		_ = json.Unmarshal([]byte(action.OptionsJSON), &options)
		valid := false
		for _, option := range options {
			if option == response {
				valid = true
				break
			}
		}
		if !valid {
			return appError(CodeQueueActionInvalid, "响应选项无效", nil)
		}
		if action.ExpiresAt != nil && action.ExpiresAt.Before(now) {
			return appError(CodeQueueActionStale, "等待操作已过期", nil)
		}
		if response != "cancel" && response != "pause" {
			if err := authorizeJobContinuationTx(tx, actor, job, "respond"); err != nil {
				return err
			}
		}
		var checkpoint map[string]any
		if err := json.Unmarshal([]byte(job.CheckpointJSON), &checkpoint); err != nil {
			return fmt.Errorf("decode job checkpoint for action response: %w", err)
		}
		if checkpoint == nil {
			checkpoint = map[string]any{}
		}
		checkpoint["action_response"] = map[string]any{"version": version, "action_type": action.ActionType, "value": response}
		checkpointJSON, err := json.Marshal(checkpoint)
		if err != nil || len(checkpointJSON) > 64*1024 {
			return appError(CodeInvalidRequest, "任务检查点无效", err)
		}
		if err := validatePrivateState(checkpointJSON); err != nil {
			return err
		}
		if err := tx.Model(&action).Updates(map[string]any{"response": response, "responded_by": actor.User.ID, "responded_at": now}).Error; err != nil {
			return err
		}
		if err := tx.Model(&job).Updates(map[string]any{"status": models.JobStatusQueued, "revision": job.Revision + 1, "checkpoint_json": string(checkpointJSON), "updated_at": now}).Error; err != nil {
			return err
		}
		if err := recordJobEvent(tx, id, "action.responded", models.JobStatusWaitingUserAction, models.JobStatusQueued, &actor.User.ID, "", now); err != nil {
			return err
		}
		return s.audit.Record(tx, &actor.User.ID, "jobs.respond", "job", id, "success", map[string]any{"version": version, "option": response}, request)
	})
	if err != nil {
		return JobDTO{}, err
	}
	s.wake()
	var changed models.Job
	if s.db.First(&changed, "id = ?", id).Error == nil {
		s.publish(changed, "job.status_changed")
	}
	return s.Get(actor, id)
}

func (s *QueueService) Policies(actor Actor) ([]models.QueuePolicy, error) {
	if !actor.Can(authz.PermissionJobsReadAll) && !actor.Can(authz.PermissionJobsReadOwn) {
		return nil, appError(CodePermissionDenied, "没有查看队列策略的权限", nil)
	}
	var policies []models.QueuePolicy
	err := s.db.Order("job_type").Find(&policies).Error
	return policies, err
}
func (s *QueueService) UpdatePolicy(actor Actor, jobType string, revision uint64, concurrency, resourceConcurrency, maxAttempts, leaseSeconds int, request RequestContext) (models.QueuePolicy, error) {
	if !actor.Can(authz.PermissionQueuePoliciesManage) {
		return models.QueuePolicy{}, appError(CodePermissionDenied, "没有管理队列策略的权限", nil)
	}
	if concurrency < 1 || resourceConcurrency < 0 || maxAttempts < 1 || leaseSeconds < 5 {
		return models.QueuePolicy{}, appError(CodeInvalidRequest, "队列策略无效", nil)
	}
	now := s.clock.Now()
	result := s.db.Model(&models.QueuePolicy{}).Where("job_type = ? AND revision = ?", jobType, revision).Updates(map[string]any{"concurrency": concurrency, "resource_concurrency": resourceConcurrency, "max_attempts": maxAttempts, "lease_seconds": leaseSeconds, "revision": revision + 1, "updated_at": now})
	if result.Error != nil {
		return models.QueuePolicy{}, result.Error
	}
	if result.RowsAffected != 1 {
		return models.QueuePolicy{}, appError(CodeQueuePolicyConflict, "队列策略已变化，请刷新", nil)
	}
	if err := s.audit.Record(s.db, &actor.User.ID, "queue_policies.update", "queue_policy", jobType, "success", map[string]any{"concurrency": concurrency, "resource_concurrency": resourceConcurrency}, request); err != nil {
		return models.QueuePolicy{}, err
	}
	var policy models.QueuePolicy
	err := s.db.First(&policy, "job_type = ?", jobType).Error
	s.wake()
	if s.events != nil {
		s.events.Publish(JobEvent{Type: "queue.policy_changed", At: now})
	}
	return policy, err
}

type ClaimedJob struct {
	Job                     models.Job
	Attempt                 models.JobAttempt
	LeaseToken              string
	ObservationContinuation bool
}

func (s *QueueService) Claim(jobTypes []string) (*ClaimedJob, error) {
	now := s.clock.Now()
	var claimed *ClaimedJob
	err := s.db.Transaction(func(tx *gorm.DB) error {
		var policies []models.QueuePolicy
		q := tx.Order("job_type")
		if len(jobTypes) > 0 {
			q = q.Where("job_type IN ?", jobTypes)
		}
		if err := q.Find(&policies).Error; err != nil {
			return err
		}
		readinessCache := make(map[uint]MediaLibraryReadiness)
		capacityCache := make(downloadClaimAdmissionCache)
		for _, policy := range policies {
			var active int64
			if err := tx.Model(&models.Job{}).Where("job_type = ? AND status = ? AND lease_expires_at > ?", policy.JobType, models.JobStatusRunning, now).Count(&active).Error; err != nil {
				return err
			}
			if active >= int64(policy.Concurrency) {
				continue
			}
			var candidates []models.Job
			if err := tx.Where("job_type = ? AND status = ? AND (next_attempt_at IS NULL OR next_attempt_at <= ?)", policy.JobType, models.JobStatusQueued, now).Order("priority DESC, lane_position, created_at, id").Find(&candidates).Error; err != nil {
				return err
			}
			for _, candidate := range candidates {
				blocked, gateErr := libraryJobBlocked(tx, candidate, readinessCache)
				if gateErr != nil {
					return gateErr
				}
				if blocked {
					continue
				}
				if policy.ResourceConcurrency > 0 && candidate.ResourceKey != "" {
					var resourceActive int64
					if err := tx.Model(&models.Job{}).Where("resource_key = ? AND status = ? AND lease_expires_at > ?", candidate.ResourceKey, models.JobStatusRunning, now).Count(&resourceActive).Error; err != nil {
						return err
					}
					if resourceActive >= int64(policy.ResourceConcurrency) {
						continue
					}
				}
				admitted, admissionErr := admitDownloadJobTx(tx, candidate, now, capacityCache)
				if admissionErr != nil {
					return admissionErr
				}
				if !admitted {
					continue
				}
				token, hash, err := newLeaseToken()
				if err != nil {
					return err
				}
				attempt, continuation, err := downloadObservationAttemptTx(tx, candidate)
				if err != nil {
					return err
				}
				nextAttempt := candidate.AttemptCount + 1
				if continuation {
					nextAttempt = candidate.AttemptCount
				}
				expires := now.Add(time.Duration(policy.LeaseSeconds) * time.Second)
				result := tx.Model(&models.Job{}).Where("id = ? AND status = ? AND revision = ?", candidate.ID, models.JobStatusQueued, candidate.Revision).Updates(map[string]any{"status": models.JobStatusRunning, "revision": candidate.Revision + 1, "lease_token_hash": hash, "lease_expires_at": expires, "heartbeat_at": now, "started_at": gorm.Expr("COALESCE(started_at, ?)", now), "started_generation": candidate.Generation, "attempt_count": nextAttempt, "updated_at": now})
				if result.Error != nil {
					return result.Error
				}
				if result.RowsAffected != 1 {
					continue
				}
				if continuation {
					resumed := tx.Model(&models.JobAttempt{}).Where("id = ? AND job_id = ? AND attempt_number = ? AND lease_token_hash = ? AND status = ? AND safe_error_code = '' AND safe_error_message = '' AND finished_at IS NOT NULL", attempt.ID, candidate.ID, nextAttempt, attempt.LeaseTokenHash, models.JobStatusRetryWait).Updates(map[string]any{"lease_token_hash": hash, "status": models.JobStatusRunning, "finished_at": nil, "safe_error_code": "", "safe_error_message": ""})
					if resumed.Error != nil {
						return resumed.Error
					}
					if resumed.RowsAffected != 1 {
						return appError(CodeQueueStateConflict, "状态核对的原执行记录已变化", nil)
					}
					attempt.LeaseTokenHash, attempt.Status, attempt.FinishedAt = hash, models.JobStatusRunning, nil
					attempt.SafeErrorCode, attempt.SafeErrorMessage = "", ""
				} else {
					attempt = models.JobAttempt{JobID: candidate.ID, AttemptNumber: nextAttempt, LeaseTokenHash: hash, Status: models.JobStatusRunning, StartedAt: now}
					if err := tx.Create(&attempt).Error; err != nil {
						return err
					}
					if err := recordJobEvent(tx, candidate.ID, "claimed", models.JobStatusQueued, models.JobStatusRunning, nil, "", now); err != nil {
						return err
					}
				}
				candidate.Status = models.JobStatusRunning
				candidate.Revision++
				candidate.LeaseTokenHash = hash
				candidate.LeaseExpiresAt = &expires
				candidate.HeartbeatAt = &now
				candidate.AttemptCount = nextAttempt
				candidate.StartedGeneration = candidate.Generation
				claimed = &ClaimedJob{Job: candidate, Attempt: attempt, LeaseToken: token, ObservationContinuation: continuation}
				return nil
			}
		}
		return nil
	})
	if err == nil && claimed != nil {
		s.publish(claimed.Job, "job.status_changed")
	}
	return claimed, err
}

// A normal download observation yields its short lease, not its logical
// acquisition attempt. Reopen only the exact same-generation, error-free wait;
// failures, controls and expired leases always retain ordinary new-attempt rules.
// Both Job and Attempt receive a fresh lease hash in Claim's writer transaction.
func downloadObservationAttemptTx(tx *gorm.DB, job models.Job) (models.JobAttempt, bool, error) {
	var attempt models.JobAttempt
	if job.JobType != "download" || job.Status != models.JobStatusQueued || job.LastErrorCode != "" || job.LastErrorMessage != "" || job.InterruptStatus != "" || job.CancellationAsked || job.AttemptCount < 1 || job.StartedGeneration == 0 || job.StartedGeneration != job.Generation {
		return attempt, false, nil
	}
	err := tx.Where("job_id = ? AND attempt_number = ?", job.ID, job.AttemptCount).Order("id DESC").First(&attempt).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return models.JobAttempt{}, false, nil
	}
	if err != nil {
		return models.JobAttempt{}, false, err
	}
	return attempt, attempt.Status == models.JobStatusRetryWait && attempt.SafeErrorCode == "" && attempt.SafeErrorMessage == "" && attempt.FinishedAt != nil, nil
}

func newLeaseToken() (string, string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", "", err
	}
	token := hex.EncodeToString(raw)
	sum := sha256.Sum256([]byte(token))
	return token, hex.EncodeToString(sum[:]), nil
}
func leaseHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
func (s *QueueService) verifyLease(tx *gorm.DB, id, token string) (models.Job, error) {
	var job models.Job
	if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&job, "id = ?", id).Error; err != nil {
		return job, queueNotFound(err)
	}
	now := s.clock.Now()
	if job.Status != models.JobStatusRunning || job.LeaseTokenHash == "" || job.LeaseTokenHash != leaseHash(token) || job.LeaseExpiresAt == nil || !job.LeaseExpiresAt.After(now) {
		return job, appError(CodeQueueLeaseInvalid, "任务租约已失效", nil)
	}
	return job, nil
}

func (s *QueueService) Heartbeat(id, token string, progress *float64, processed, total *int64, speed *float64, eta *int64) error {
	_, err := s.heartbeat(id, token, progress, processed, total, speed, eta, true)
	return err
}

// renewLease extends scheduler ownership without publishing a synthetic
// progress event. Worker heartbeats retain their progress/event semantics.
func (s *QueueService) renewLease(id, token string) (time.Duration, error) {
	return s.heartbeat(id, token, nil, nil, nil, nil, nil, false)
}

func (s *QueueService) heartbeat(id, token string, progress *float64, processed, total *int64, speed *float64, eta *int64, publishProgress bool) (time.Duration, error) {
	var published models.Job
	var leaseDuration time.Duration
	err := withForegroundTransaction(context.Background(), s.db, s.writeAdmission, func(tx *gorm.DB) error {
		job, err := s.verifyLease(tx, id, token)
		if err != nil {
			return err
		}
		var policy models.QueuePolicy
		if err := tx.First(&policy, "job_type = ?", job.JobType).Error; err != nil {
			return err
		}
		now := s.clock.Now()
		leaseDuration = time.Duration(policy.LeaseSeconds) * time.Second
		expires := now.Add(leaseDuration)
		updates := map[string]any{"lease_expires_at": expires, "heartbeat_at": now, "updated_at": now}
		if progress != nil {
			if *progress < 0 || *progress > 100 {
				return appError(CodeInvalidRequest, "任务进度无效", nil)
			}
			updates["progress"] = *progress
		}
		if processed != nil {
			updates["processed_items"] = *processed
		}
		if total != nil {
			updates["total_items"] = *total
		}
		if speed != nil {
			updates["speed"] = *speed
		}
		if eta != nil {
			updates["eta_seconds"] = *eta
		}
		if err := tx.Model(&job).Updates(updates).Error; err != nil {
			return err
		}
		published = job
		return nil
	})
	if err == nil && publishProgress {
		s.publish(published, "job.progress")
	}
	return leaseDuration, err
}

func (s *QueueService) SaveCheckpoint(id, token string, target any) error {
	raw, err := json.Marshal(target)
	if err != nil || len(raw) > 64*1024 {
		return appError(CodeInvalidRequest, "任务检查点无效", err)
	}
	if string(raw) == "null" {
		raw = []byte("{}")
	}
	if err := validatePrivateState(raw); err != nil {
		return err
	}
	now := s.clock.Now()
	err = s.db.Transaction(func(tx *gorm.DB) error {
		job, err := s.verifyLease(tx, id, token)
		if err != nil {
			return err
		}
		return tx.Model(&job).Updates(map[string]any{"checkpoint_json": string(raw), "updated_at": now}).Error
	})
	return err
}

type WaitForAction struct {
	ActionType string
	Prompt     string
	Options    []string
	Preview    map[string]string
	Checkpoint any
	ExpiresAt  *time.Time
}

func (s *QueueService) Wait(id, token string, input WaitForAction) error {
	if input.ActionType == "" || input.Prompt == "" || len(input.Options) == 0 {
		return appError(CodeInvalidRequest, "等待操作信息无效", nil)
	}
	if err := validatePublicText(input.Prompt); err != nil {
		return err
	}
	for key, value := range input.Preview {
		if err := validatePublicText(key); err != nil {
			return err
		}
		if err := validatePublicText(value); err != nil {
			return err
		}
	}
	options, _ := json.Marshal(input.Options)
	preview, _ := json.Marshal(input.Preview)
	checkpoint, err := json.Marshal(input.Checkpoint)
	if err != nil || len(checkpoint) > 64*1024 {
		return appError(CodeInvalidRequest, "任务检查点无效", err)
	}
	if string(checkpoint) == "null" {
		checkpoint = []byte("{}")
	}
	if err := validatePrivateState(checkpoint); err != nil {
		return err
	}
	now := s.clock.Now()
	err = s.db.Transaction(func(tx *gorm.DB) error {
		job, err := s.verifyLease(tx, id, token)
		if err != nil {
			return err
		}
		var version uint64
		if err := tx.Model(&models.JobActionRequest{}).Where("job_id = ?", id).Select("COALESCE(MAX(version), 0)").Scan(&version).Error; err != nil {
			return err
		}
		action := models.JobActionRequest{JobID: id, Version: version + 1, ActionType: safeLabel(input.ActionType, 64), Prompt: safeLabel(input.Prompt, 512), OptionsJSON: string(options), PreviewJSON: string(preview), ExpiresAt: input.ExpiresAt, CreatedAt: now}
		if err := tx.Create(&action).Error; err != nil {
			return err
		}
		updates := map[string]any{"status": models.JobStatusWaitingUserAction, "revision": job.Revision + 1, "checkpoint_json": string(checkpoint), "updated_at": now}
		releaseLease(updates)
		if err := tx.Model(&job).Updates(updates).Error; err != nil {
			return err
		}
		if err := recordJobEvent(tx, id, "action.required", models.JobStatusRunning, models.JobStatusWaitingUserAction, nil, "", now); err != nil {
			return err
		}
		return closeAttempt(tx, job, models.JobStatusWaitingUserAction, "", "", now)
	})
	if err == nil {
		var job models.Job
		if s.db.First(&job, "id = ?", id).Error == nil {
			s.publish(job, "job.action_required")
		}
	}
	return err
}

func (s *QueueService) Complete(id, token string) error {
	return s.finishLease(id, token, models.JobStatusCompleted, "", "", nil)
}
func (s *QueueService) Fail(id, token, code, message string) error {
	if err := validatePublicText(message); err != nil {
		message = "任务执行失败，详细信息已隐藏"
	}
	return s.finishLease(id, token, models.JobStatusFailed, safeLabel(code, 96), safeLabel(message, 512), nil)
}
func (s *QueueService) RetryLater(id, token, code, message string, next time.Time) error {
	_, err := s.scheduleRetry(id, token, code, message, next)
	return err
}
func (s *QueueService) scheduleRetry(id, token, code, message string, next time.Time) (string, error) {
	if err := validatePublicText(message); err != nil {
		message = "任务执行失败，详细信息已隐藏"
	}
	return s.finishLeaseWithStatus(id, token, models.JobStatusRetryWait, safeLabel(code, 96), safeLabel(message, 512), &next)
}
func (s *QueueService) finishLease(id, token, status, code, message string, next *time.Time) error {
	_, err := s.finishLeaseWithStatus(id, token, status, code, message, next)
	return err
}
func (s *QueueService) finishLeaseWithStatus(id, token, status, code, message string, next *time.Time) (string, error) {
	now := s.clock.Now()
	var finalStatus string
	err := s.db.Transaction(func(tx *gorm.DB) error {
		job, err := s.verifyLease(tx, id, token)
		if err != nil {
			return err
		}
		if job.InterruptStatus != "" {
			return s.acknowledgeInterruptTx(tx, job, now)
		}
		pendingControl, cancelled, controlErr := downloadControlCompletion(tx, job)
		if controlErr != nil {
			return controlErr
		}
		if pendingControl {
			status, code, message = models.JobStatusRetryWait, downloadCancellationPending, downloadControlMessage(job.PayloadJSON)
			retry := now.Add(time.Minute)
			next = &retry
		} else if cancelled {
			status, code, message, next = models.JobStatusCancelled, "", "", nil
		}
		finalStatus = status
		finished := any(now)
		if status == models.JobStatusRetryWait {
			finished = nil
		}
		failureRetryCount := job.FailureRetryCount
		if status == models.JobStatusRetryWait && retryWaitConsumesFailureBudget(code) {
			var policy models.QueuePolicy
			if err := tx.First(&policy, "job_type = ?", job.JobType).Error; err != nil {
				return err
			}
			failureRetryCount++
			maxAttempts := policy.MaxAttempts
			if maxAttempts < 1 {
				maxAttempts = 1
			}
			if failureRetryCount >= maxAttempts {
				finalStatus = models.JobStatusFailed
				finished = now
				next = nil
				if job.JobType == "transfer" {
					message = transferFailureReason(code, message) + "，已达到自动重试上限"
				}
			}
		}
		if status == models.JobStatusCompleted && job.Generation > job.StartedGeneration {
			finalStatus = models.JobStatusQueued
			finished = nil
			failureRetryCount = 0
		}
		if finalStatus == models.JobStatusFailed && job.JobType == "download" {
			message = terminalDownloadFailureMessage(code, message)
			if err := finalizeFailedDownloadTx(tx, job, code, message, now); err != nil {
				return err
			}
		}
		var observationPosition int64
		if job.JobType == "download" && finalStatus == models.JobStatusRetryWait && code == "" {
			if err := tx.Model(&models.Job{}).Where("job_type = ? AND priority = ?", job.JobType, job.Priority).Select("COALESCE(MAX(lane_position),0)").Scan(&observationPosition).Error; err != nil {
				return err
			}
		}
		updates := map[string]any{"status": finalStatus, "revision": job.Revision + 1, "failure_retry_count": failureRetryCount, "last_error_code": code, "last_error_message": message, "next_attempt_at": next, "finished_at": finished, "updated_at": now}
		if observationPosition > 0 {
			updates["lane_position"] = observationPosition + 1000
		}
		if finalStatus == models.JobStatusQueued {
			updates["history_cleared_at"] = nil
		}
		releaseLease(updates)
		if err := tx.Model(&job).Updates(updates).Error; err != nil {
			return err
		}
		if err := finalizeTerminalNoIOCatalogJobTx(tx, job.ID); err != nil {
			return err
		}
		if !(job.JobType == "download" && finalStatus == models.JobStatusRetryWait && code == "" && message == "") {
			if err := recordJobEvent(tx, id, "worker.finished", models.JobStatusRunning, finalStatus, nil, code, now); err != nil {
				return err
			}
		}
		return closeAttempt(tx, job, finalStatus, code, message, now)
	})
	if err == nil {
		s.wake()
		var job models.Job
		if s.db.First(&job, "id = ?", id).Error == nil {
			s.publish(job, "job.status_changed")
		}
	}
	return finalStatus, err
}

// Credential/readiness waits are blocked on user or external state rather than
// repeated execution failure. They remain visible and resumable without using
// the ordinary bounded failure budget. Empty-code retry_at is scheduled work.
func retryWaitConsumesFailureBudget(code string) bool {
	switch strings.TrimSpace(code) {
	case "", "offline_clock_unknown", "transfer_reconciliation_pending", "node_execution_stop_pending", "node_execution_exit_unknown", "node_execution_control_upgrade_required", nodeprotocol.ErrorReconciliationNeeded, nodeprotocol.ErrorExportPreparing, downloadCancellationPending, "downloader_submission_unconfirmed", "downloader_submit_unknown", "downloader_selection_result_unknown", "downloader_share_result_unknown", "pan115_auth_expired", "pan115_cookie_invalid", "credentials_required", "media_library_not_ready", "download_tracking_persist_wait", quarkReorganizationPending, quarkStructurePending, CodeMediaUpgradePending, CodeMediaUpgradeSeedingBusy, "media_upgrade_artifacts_pending":
		return false
	default:
		return true
	}
}

func (s *QueueService) acknowledgeInterruptTx(tx *gorm.DB, job models.Job, now time.Time) error {
	if _, pending, err := pendingDownloadControlTask(tx, job); err != nil {
		return err
	} else if pending {
		message := downloadControlMessage(job.PayloadJSON)
		updates := map[string]any{"status": models.JobStatusRetryWait, "interrupt_status": "", "cancellation_asked": false, "revision": job.Revision + 1, "next_attempt_at": now.Add(time.Minute), "finished_at": nil, "last_error_code": downloadCancellationPending, "last_error_message": message, "updated_at": now}
		releaseLease(updates)
		if err := tx.Model(&job).Updates(updates).Error; err != nil {
			return err
		}
		return closeAttempt(tx, job, models.JobStatusRetryWait, downloadCancellationPending, message, now)
	}

	updates := map[string]any{"status": job.InterruptStatus, "interrupt_status": "", "cancellation_asked": false, "revision": job.Revision + 1, "checkpoint_json": clearProviderControlOrigin(job.CheckpointJSON), "last_error_code": "", "last_error_message": "", "updated_at": now}
	if job.InterruptStatus == models.JobStatusCancelled {
		updates["finished_at"] = now
	}
	releaseLease(updates)
	if err := tx.Model(&job).Updates(updates).Error; err != nil {
		return err
	}
	if err := finalizeTerminalNoIOCatalogJobTx(tx, job.ID); err != nil {
		return err
	}
	if err := recordJobEvent(tx, job.ID, "worker.interrupted", models.JobStatusRunning, job.InterruptStatus, nil, "", now); err != nil {
		return err
	}
	return closeAttempt(tx, job, job.InterruptStatus, "", "", now)
}
func closeAttempt(tx *gorm.DB, job models.Job, status, code, message string, now time.Time) error {
	return tx.Model(&models.JobAttempt{}).Where("job_id = ? AND attempt_number = ? AND finished_at IS NULL", job.ID, job.AttemptCount).Updates(map[string]any{"status": status, "safe_error_code": code, "safe_error_message": message, "finished_at": now}).Error
}

func (s *QueueService) PromoteDueRetries() error {
	now := s.clock.Now()
	var due []models.Job
	if err := s.db.Where("status = ? AND next_attempt_at <= ?", models.JobStatusRetryWait, now).Find(&due).Error; err != nil {
		return err
	}
	result := s.db.Model(&models.Job{}).Where("status = ? AND next_attempt_at <= ?", models.JobStatusRetryWait, now).Updates(map[string]any{"status": models.JobStatusQueued, "next_attempt_at": nil, "revision": gorm.Expr("revision + 1"), "updated_at": now})
	if result.Error == nil && result.RowsAffected > 0 {
		s.wake()
		for _, job := range due {
			job.Status = models.JobStatusQueued
			s.publish(job, "job.status_changed")
		}
	}
	return result.Error
}
func (s *QueueService) RecoverExpiredLeases() error {
	now := s.clock.Now()
	var recovered []models.Job
	err := s.db.Transaction(func(tx *gorm.DB) error {
		policies := map[string]models.QueuePolicy{}
		loadPolicy := func(jobType string) (models.QueuePolicy, error) {
			if policy, ok := policies[jobType]; ok {
				return policy, nil
			}
			var policy models.QueuePolicy
			if err := tx.First(&policy, "job_type = ?", jobType).Error; err != nil {
				return models.QueuePolicy{}, err
			}
			policies[jobType] = policy
			return policy, nil
		}
		var jobs []models.Job
		if err := tx.Where("status = ? AND lease_expires_at <= ?", models.JobStatusRunning, now).Find(&jobs).Error; err != nil {
			return err
		}
		for _, job := range jobs {
			policy, err := loadPolicy(job.JobType)
			if err != nil {
				return err
			}
			status := models.JobStatusRetryWait
			next := any(now)
			code := codeQueueWorkerLeaseExpired
			message := "任务执行中断，将从上次保存的进度继续"
			pendingInterrupt := job.InterruptStatus == models.JobStatusPaused || job.InterruptStatus == models.JobStatusCancelled
			_, controlPending, controlErr := pendingDownloadControlTask(tx, job)
			if controlErr != nil {
				return controlErr
			}
			if controlPending {
				status, next, code, message = models.JobStatusQueued, nil, downloadCancellationPending, downloadControlMessage(job.PayloadJSON)
			} else if pendingInterrupt {
				status = models.JobStatusQueued
				next = nil
				code = "worker_interrupt_recovered"
				message = "任务控制操作中断，已重新排队等待核对"
			} else {
				streak, err := consecutiveLeaseExpiryAttempts(tx, job.ID, job.AttemptCount-1, policy.MaxAttempts)
				if err != nil {
					return err
				}
				if streak+1 >= policy.MaxAttempts {
					status = models.JobStatusFailed
					next = nil
					message = "任务执行连续中断，已达到自动重试上限"
				}
			}
			updates := map[string]any{"status": status, "revision": job.Revision + 1, "next_attempt_at": next, "last_error_code": code, "last_error_message": message, "updated_at": now}
			if !pendingInterrupt {
				updates["interrupt_status"] = ""
				updates["cancellation_asked"] = false
			}
			if status == models.JobStatusCancelled || status == models.JobStatusFailed {
				updates["finished_at"] = now
			}
			releaseLease(updates)
			if err := tx.Model(&job).Updates(updates).Error; err != nil {
				return err
			}
			if err := recordJobEvent(tx, job.ID, "lease.expired", models.JobStatusRunning, status, nil, code, now); err != nil {
				return err
			}
			if err := closeAttempt(tx, job, status, code, message, now); err != nil {
				return err
			}
			job.Status = status
			recovered = append(recovered, job)
		}

		var unresolved []models.Job
		if err := tx.Model(&models.Job{}).Select("jobs.*").Joins("JOIN download_tasks t ON t.job_id=jobs.id AND t.owner_id=jobs.owner_id").Where("jobs.job_type = 'download' AND jobs.status = ? AND t.phase = ? AND t.provider_task_id = '' AND jobs.last_error_code IN ?", models.JobStatusFailed, models.DownloadTaskStatusSubmitting, []string{"downloader_submission_unconfirmed", "downloader_submit_unknown", "downloader_selection_result_unknown", "downloader_share_result_unknown"}).Limit(200).Find(&unresolved).Error; err != nil {
			return err
		}
		for _, job := range unresolved {
			updates := map[string]any{"status": models.JobStatusRetryWait, "next_attempt_at": now.Add(time.Minute), "finished_at": nil, "revision": job.Revision + 1, "updated_at": now}
			releaseLease(updates)
			if err := tx.Model(&job).Updates(updates).Error; err != nil {
				return err
			}
			if err := recordJobEvent(tx, job.ID, "download.original_reconciliation_recovered", models.JobStatusFailed, models.JobStatusRetryWait, nil, job.LastErrorCode, now); err != nil {
				return err
			}
			job.Status = models.JobStatusRetryWait
			recovered = append(recovered, job)
		}

		// Older builds compared a lease failure against the total number of
		// claims. A long-lived provider task could therefore become terminal
		// after many ordinary RetryLater cycles even though only one worker
		// lease had been lost. Re-open only those false terminals whose actual
		// consecutive lease-expiry streak is still below the configured limit.
		var falseTerminals []models.Job
		if err := tx.Where("status = ? AND last_error_code = ?", models.JobStatusFailed, codeQueueWorkerLeaseExpired).Find(&falseTerminals).Error; err != nil {
			return err
		}
		for _, job := range falseTerminals {
			policy, err := loadPolicy(job.JobType)
			if err != nil {
				return err
			}
			streak, err := consecutiveLeaseExpiryAttempts(tx, job.ID, job.AttemptCount, policy.MaxAttempts)
			if err != nil {
				return err
			}
			if streak == 0 || streak >= policy.MaxAttempts {
				continue
			}
			updates := map[string]any{
				"status":             models.JobStatusQueued,
				"revision":           job.Revision + 1,
				"next_attempt_at":    nil,
				"finished_at":        nil,
				"last_error_message": "任务执行中断，已重新排队等待恢复",
				"updated_at":         now,
			}
			releaseLease(updates)
			if err := tx.Model(&job).Updates(updates).Error; err != nil {
				return err
			}
			if err := recordJobEvent(tx, job.ID, "lease.false_terminal_recovered", models.JobStatusFailed, models.JobStatusQueued, nil, codeQueueWorkerLeaseExpired, now); err != nil {
				return err
			}
			job.Status = models.JobStatusQueued
			recovered = append(recovered, job)
		}
		return nil
	})
	if err == nil {
		if len(recovered) > 0 {
			s.wake()
		}
		for _, job := range recovered {
			s.publish(job, "job.status_changed")
		}
	}
	return err
}

func consecutiveLeaseExpiryAttempts(tx *gorm.DB, jobID string, throughAttempt, limit int) (int, error) {
	if throughAttempt <= 0 || limit <= 0 {
		return 0, nil
	}
	var attempts []models.JobAttempt
	if err := tx.Select("attempt_number", "safe_error_code").
		Where("job_id = ? AND attempt_number <= ?", jobID, throughAttempt).
		Order("attempt_number DESC").
		Limit(limit).
		Find(&attempts).Error; err != nil {
		return 0, err
	}
	streak := 0
	for _, attempt := range attempts {
		if attempt.SafeErrorCode != codeQueueWorkerLeaseExpired {
			break
		}
		streak++
	}
	return streak, nil
}

func queueNotFound(err error) error {
	if err == gorm.ErrRecordNotFound {
		return appError(CodeNotFound, "任务不存在", err)
	}
	return err
}
