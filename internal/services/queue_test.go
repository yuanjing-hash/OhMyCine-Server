package services

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/authz"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/database"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	"gorm.io/gorm"
)

type fakeQueueClock struct{ now time.Time }

func (c *fakeQueueClock) Now() time.Time { return c.now }

func queueFixture(t *testing.T) (*QueueService, Actor, *fakeQueueClock) {
	t.Helper()
	db, err := database.Open(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := database.Migrate(db); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 8, 13, 8, 0, 0, 0, time.UTC)
	user := models.User{Username: "queue-owner", UsernameNormalized: "queue-owner", DisplayName: "Queue Owner", PasswordHash: "x", Status: models.UserStatusActive, CreatedAt: now, UpdatedAt: now}
	if err := db.Create(&user).Error; err != nil {
		t.Fatal(err)
	}
	permissions := map[string]struct{}{}
	for _, code := range []string{authz.PermissionJobsReadAll, authz.PermissionJobsControlAll, authz.PermissionJobsRespond, authz.PermissionJobsReorder, authz.PermissionQueuePoliciesManage} {
		permissions[code] = struct{}{}
	}
	clock := &fakeQueueClock{now: now}
	service := NewQueueService(db, NewAuditService(db))
	service.SetClock(clock)
	return service, Actor{User: user, Permissions: permissions}, clock
}

// Transactional reauthorization uses actual database authority, rather than
// the in-memory convenience Actor used by service-only fixtures.
func persistFixtureAuthority(t *testing.T, db *gorm.DB, actor Actor) {
	t.Helper()
	for code := range actor.Permissions {
		rule := models.UserAuthorizationRule{UserID: actor.User.ID, PermissionCode: code, Effect: models.AuthorizationEffectAllow, CreatedBy: actor.User.ID}
		if err := db.Where("user_id = ? AND permission_code = ? AND resource_type = '' AND resource_id = ''", actor.User.ID, code).FirstOrCreate(&rule).Error; err != nil {
			t.Fatal(err)
		}
	}
}

func enqueueFake(t *testing.T, service *QueueService, actor Actor, name, resource string) JobDTO {
	t.Helper()
	job, err := service.Enqueue(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "fake", Priority: 10, DisplayName: name, ResourceKey: resource, Payload: map[string]any{"step": 1}})
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func TestQueueLaneOrderingClaimCapacityAndLeaseGuard(t *testing.T) {
	service, actor, _ := queueFixture(t)
	first := enqueueFake(t, service, actor, "First", "provider-a")
	second := enqueueFake(t, service, actor, "Second", "provider-b")
	third := enqueueFake(t, service, actor, "Third", "provider-c")
	if _, err := service.Lane(actor, "fake", 10); err != nil {
		t.Fatal(err)
	}
	ordered := []LaneRevision{{ID: third.ID, Revision: third.Revision}, {ID: first.ID, Revision: first.Revision}, {ID: second.ID, Revision: second.Revision}}
	lane, err := service.Reorder(actor, "fake", 10, ordered, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	if lane[0].ID != third.ID || *lane[0].LaneRank != 1 {
		t.Fatalf("lane=%+v", lane)
	}
	claimed, err := service.Claim([]string{"fake"})
	if err != nil {
		t.Fatal(err)
	}
	if claimed == nil || claimed.Job.ID != third.ID {
		t.Fatalf("claimed=%+v", claimed)
	}
	if _, err := service.Reorder(actor, "fake", 10, ordered, RequestContext{}); ErrorCode(err) != CodeQueueOrderConflict {
		t.Fatalf("reorder conflict=%v", err)
	}
	if err := service.Complete(claimed.Job.ID, "stale-token"); ErrorCode(err) != CodeQueueLeaseInvalid {
		t.Fatalf("stale lease=%v", err)
	}
	if err := service.Complete(claimed.Job.ID, claimed.LeaseToken); err != nil {
		t.Fatal(err)
	}
}

func TestDownloadQueueAllowsUnkeyedQBittorrentJobsWhileSerializingProviderKey(t *testing.T) {
	service, actor, _ := queueFixture(t)
	enqueue := func(name, resource string) JobDTO {
		job, err := service.Enqueue(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "download", DisplayName: name, ResourceKey: resource, Payload: map[string]any{"step": 1}})
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	qbitA := enqueue("qbit-a", "")
	qbitB := enqueue("qbit-b", "")
	panA := enqueue("pan-a", "downloader:pan")
	panB := enqueue("pan-b", "downloader:pan")
	claimed := map[string]struct{}{}
	for index := 0; index < 3; index++ {
		job, err := service.Claim([]string{"download"})
		if err != nil || job == nil {
			t.Fatalf("claim %d=%+v err=%v", index, job, err)
		}
		claimed[job.Job.ID] = struct{}{}
	}
	for _, id := range []string{qbitA.ID, qbitB.ID} {
		if _, ok := claimed[id]; !ok {
			t.Fatalf("qBittorrent job %s remained serialized: claimed=%v", id, claimed)
		}
	}
	panClaims := 0
	for _, id := range []string{panA.ID, panB.ID} {
		if _, ok := claimed[id]; ok {
			panClaims++
		}
	}
	if panClaims != 1 {
		t.Fatalf("same 115 provider claims=%d, want 1", panClaims)
	}
	if next, err := service.Claim([]string{"download"}); err != nil || next != nil {
		t.Fatalf("second 115 task bypassed resource limit: next=%+v err=%v", next, err)
	}
}

func TestDownloadAcquisitionAdmissionSurvivesYieldsAndKeepsDownloaderFairness(t *testing.T) {
	queue, actor, clock := queueFixture(t)
	for _, record := range []models.Downloader{{ID: "capacity-a", Name: "A", NameNormalized: "a", Type: models.DownloaderTypeFake, Enabled: true, MaxConcurrentDownloads: 2, CapabilitiesJSON: "{}"}, {ID: "capacity-b", Name: "B", NameNormalized: "b", Type: models.DownloaderTypeFake, Enabled: true, MaxConcurrentDownloads: 1, CapabilitiesJSON: "{}"}} {
		if err := queue.db.Create(&record).Error; err != nil {
			t.Fatal(err)
		}
	}
	enqueue := func(id, downloader, group, control string, priority int) models.DownloadTask {
		task := models.DownloadTask{ID: id, OwnerID: actor.User.ID, DownloaderID: &downloader, DownloaderName: downloader, ProviderType: models.DownloaderTypeFake, SourceCiphertext: "encrypted-fixture", DisplayName: id, Phase: models.DownloadTaskStatusQueued, BTSelectionGroupID: group}
		if control != "" {
			task.Phase = models.DownloadTaskStatusCancelled
		}
		_, err := queue.EnqueueWith(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "download", DisplayName: id, ResourceKey: "downloader:" + downloader, Priority: priority, Payload: downloadJobPayload{DownloadTaskID: id, ControlIntent: control}}, func(tx *gorm.DB, job models.Job) error {
			task.JobID = job.ID
			if err := tx.Create(&task).Error; err != nil {
				return err
			}
			if group != "" {
				return tx.Create(&models.BTSelectionRef{TaskID: id, GroupID: group, OwnDigest: "fixture", State: "queued", Revision: 1}).Error
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return task
	}
	var a []models.DownloadTask
	for n := 0; n < 72; n++ {
		a = append(a, enqueue(fmt.Sprintf("capacity-a-%02d", n), "capacity-a", "", "", 0))
	}
	b := enqueue("capacity-b-0", "capacity-b", "", "", 0)
	yield := func(claim *ClaimedJob) {
		t.Helper()
		if err := queue.RetryLater(claim.Job.ID, claim.LeaseToken, "", "", clock.Now().Add(10*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	for n := 0; n < 2; n++ {
		claim, err := queue.Claim([]string{"download"})
		if err != nil || claim == nil || claim.Job.ID != a[n].JobID {
			t.Fatalf("A%d=%+v %v", n, claim, err)
		}
		if err := queue.db.Model(&models.DownloadTask{}).Where("id = ?", a[n].ID).Updates(map[string]any{"provider_task_id": "native-" + a[n].ID, "phase": models.DownloadTaskStatusDownloading}).Error; err != nil {
			t.Fatal(err)
		}
		yield(claim)
	}
	claim, err := queue.Claim([]string{"download"})
	if err != nil || claim == nil || claim.Job.ID != b.JobID {
		t.Fatalf("B starved behind over 64 full A rows: %+v %v", claim, err)
	}
	if err := queue.Complete(claim.Job.ID, claim.LeaseToken); err != nil {
		t.Fatal(err)
	}
	var count int64
	if err := queue.db.Model(&models.DownloadAdmission{}).Where("downloader_id = ? AND state = 'held'", "capacity-a").Count(&count).Error; err != nil || count != 2 {
		t.Fatalf("A durable usage=%d %v", count, err)
	}
	if next, err := queue.Claim([]string{"download"}); err != nil || next != nil {
		t.Fatalf("yield freed physical slots: %+v %v", next, err)
	}
	// A group is one native acquisition even with multiple exact logical refs.
	if err := queue.db.Model(&models.Downloader{}).Where("id = ?", "capacity-a").Update("max_concurrent_downloads", 3).Error; err != nil {
		t.Fatal(err)
	}
	group := models.BTSelectionGroup{ID: "capacity-group", OwnerID: actor.User.ID, DownloaderID: "capacity-a", ScopeDigest: "scope", Workspace: t.TempDir(), Revision: 1, Generation: 1}
	if err := queue.db.Create(&group).Error; err != nil {
		t.Fatal(err)
	}
	g1 := enqueue("capacity-group-1", "capacity-a", group.ID, "", 1)
	g2 := enqueue("capacity-group-2", "capacity-a", group.ID, "", 1)
	for _, task := range []models.DownloadTask{g1, g2} {
		next, err := queue.Claim([]string{"download"})
		if err != nil || next == nil || next.Job.ID != task.JobID {
			t.Fatalf("group ref=%+v %v", next, err)
		}
		yield(next)
	}
	if err := queue.db.Model(&models.DownloadAdmission{}).Where("downloader_id = ? AND state = 'held'", "capacity-a").Count(&count).Error; err != nil || count != 3 {
		t.Fatalf("group was charged twice: %d %v", count, err)
	}
	control := enqueue("capacity-control", "capacity-a", "", "cancel", 2)
	if next, err := queue.Claim([]string{"download"}); err != nil || next == nil || next.Job.ID != control.JobID {
		t.Fatalf("full downloader blocked control: %+v %v", next, err)
	}
	if err := queue.db.Model(&models.DownloadTask{}).Where("id = ?", g1.ID).Update("phase", models.DownloadTaskStatusCompleted).Error; err != nil {
		t.Fatal(err)
	}
	if err := queue.db.Model(&models.DownloadTask{}).Where("id = ?", g2.ID).Updates(map[string]any{"phase": models.DownloadTaskStatusCancelled, "offline_stop_pending": true, "last_error_code": downloadCancellationPending}).Error; err != nil {
		t.Fatal(err)
	}
	if err := queue.db.Model(&models.BTSelectionRef{}).Where("task_id = ?", g2.ID).Update("state", "released").Error; err != nil {
		t.Fatal(err)
	}
	if err := queue.db.Transaction(func(tx *gorm.DB) error { return releaseDownloadAdmissionTx(tx, g1, clock.Now()) }); err != nil {
		t.Fatal(err)
	}
	var held models.DownloadAdmission
	if err := queue.db.First(&held, "acquisition_key = ?", "bt:"+group.ID).Error; err != nil || held.State != "held" {
		t.Fatal("another cancelled unknown ref freed the group")
	}
	if err := queue.db.Model(&models.DownloadTask{}).Where("id = ?", g2.ID).Updates(map[string]any{"offline_stop_pending": false, "last_error_code": ""}).Error; err != nil {
		t.Fatal(err)
	}
	if err := queue.db.Transaction(func(tx *gorm.DB) error { return releaseDownloadAdmissionTx(tx, g1, clock.Now()) }); err != nil {
		t.Fatal(err)
	}
	if err := queue.db.First(&held, "acquisition_key = ?", "bt:"+group.ID).Error; err != nil || held.State != "released" {
		t.Fatal("settled group did not release admission")
	}
	// Lowering affects future admission; original observations remain eligible.
	if err := queue.db.Model(&models.Job{}).Where("id IN ?", []string{g1.JobID, g2.JobID}).Updates(map[string]any{"status": models.JobStatusCompleted, "next_attempt_at": nil}).Error; err != nil {
		t.Fatal(err)
	}
	if err := queue.db.Model(&models.Job{}).Where("id = ?", control.JobID).Updates(map[string]any{"status": models.JobStatusCancelled, "lease_token_hash": "", "lease_expires_at": nil}).Error; err != nil {
		t.Fatal(err)
	}
	if err := queue.db.Model(&models.Downloader{}).Where("id = ?", "capacity-a").Update("max_concurrent_downloads", 1).Error; err != nil {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(11 * time.Minute)
	if err := queue.PromoteDueRetries(); err != nil {
		t.Fatal(err)
	}
	next, err := queue.Claim([]string{"download"})
	if err != nil || next == nil || next.Job.ID != a[0].JobID && next.Job.ID != a[1].JobID {
		t.Fatalf("lower limit blocked admitted observations: %+v %v", next, err)
	}
}

func TestQueueActionRetryRecoveryCoalescingAndPrivateState(t *testing.T) {
	service, actor, clock := queueFixture(t)
	if _, err := service.Enqueue(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "fake", DisplayName: "Unsafe", Payload: map[string]any{"nested": map[string]any{"api_token": "secret"}}}); ErrorCode(err) != CodeInvalidRequest {
		t.Fatalf("unsafe payload=%v", err)
	}
	for _, value := range []string{`C:\Media\movie.mkv`, `\\nas\media\movie.mkv`, `/srv/media/movie.mkv`, `https://cdn.example.test/movie?token=secret`} {
		if _, err := service.Enqueue(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "fake", DisplayName: "Unsafe value", Payload: map[string]any{"source": value}}); ErrorCode(err) != CodeInvalidRequest {
			t.Fatalf("unsafe value accepted %q: %v", value, err)
		}
	}
	job, err := service.Enqueue(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "fake", Priority: 1, DisplayName: "Coalesced", ResourceKey: "r", CoalescingKey: "same", Payload: map[string]any{"step": 1}})
	if err != nil {
		t.Fatal(err)
	}
	again, err := service.Enqueue(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "fake", Priority: 1, DisplayName: "Coalesced", ResourceKey: "r", CoalescingKey: "same", Payload: map[string]any{"step": 2}})
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != job.ID {
		t.Fatal("coalescing created duplicate")
	}
	claimed, err := service.Claim([]string{"fake"})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.SaveCheckpoint(claimed.Job.ID, claimed.LeaseToken, map[string]any{"page": 2}); err != nil {
		t.Fatal(err)
	}
	if err := service.Wait(claimed.Job.ID, claimed.LeaseToken, WaitForAction{ActionType: "conflict", Prompt: "Choose", Options: []string{"replace", "skip"}, Checkpoint: map[string]any{"page": 2}}); err != nil {
		t.Fatal(err)
	}
	detail, err := service.Get(actor, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if detail.Status != models.JobStatusWaitingUserAction || detail.Action == nil {
		t.Fatalf("detail=%+v", detail)
	}
	if _, err := service.Respond(actor, job.ID, detail.Action.Version, "skip", RequestContext{}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Respond(actor, job.ID, detail.Action.Version, "skip", RequestContext{}); ErrorCode(err) != CodeQueueActionStale {
		t.Fatalf("stale action=%v", err)
	}
	claimed, err = service.Claim([]string{"fake"})
	if err != nil {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(11 * time.Second)
	if err := service.RecoverExpiredLeases(); err != nil {
		t.Fatal(err)
	}
	if err := service.Complete(claimed.Job.ID, claimed.LeaseToken); ErrorCode(err) != CodeQueueLeaseInvalid {
		t.Fatalf("expired lease=%v", err)
	}
	if err := service.PromoteDueRetries(); err != nil {
		t.Fatal(err)
	}
	timeline, err := service.Timeline(actor, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(timeline) < 5 {
		t.Fatalf("timeline=%+v", timeline)
	}
}

func TestLeaseRecoveryCountsOnlyConsecutiveLeaseExpiries(t *testing.T) {
	service, actor, clock := queueFixture(t)
	job := enqueueFake(t, service, actor, "Long provider retry", "provider-a")

	for attempt := 0; attempt < 7; attempt++ {
		claimed, err := service.Claim([]string{"fake"})
		if err != nil || claimed == nil {
			t.Fatalf("retry claim %d = %+v err=%v", attempt+1, claimed, err)
		}
		if err := service.RetryLater(job.ID, claimed.LeaseToken, "pan115_auth_expired", "credential renewal required", clock.now); err != nil {
			t.Fatal(err)
		}
		if err := service.PromoteDueRetries(); err != nil {
			t.Fatal(err)
		}
	}

	for expiry := 1; expiry <= 3; expiry++ {
		claimed, err := service.Claim([]string{"fake"})
		if err != nil || claimed == nil {
			t.Fatalf("expiry claim %d = %+v err=%v", expiry, claimed, err)
		}
		clock.now = clock.now.Add(11 * time.Second)
		if err := service.RecoverExpiredLeases(); err != nil {
			t.Fatal(err)
		}
		detail, err := service.Get(actor, job.ID)
		if err != nil {
			t.Fatal(err)
		}
		want := models.JobStatusRetryWait
		if expiry == 3 {
			want = models.JobStatusFailed
		}
		if detail.Status != want || detail.LastErrorCode != codeQueueWorkerLeaseExpired {
			t.Fatalf("expiry %d detail=%+v want_status=%s", expiry, detail, want)
		}
		if expiry < 3 {
			if detail.FinishedAt != nil || detail.NextAttemptAt == nil || detail.LastErrorMessage != "任务执行中断，将从上次保存的进度继续" {
				t.Fatalf("expiry %d retry=%+v", expiry, detail)
			}
			if err := service.PromoteDueRetries(); err != nil {
				t.Fatal(err)
			}
		} else if detail.FinishedAt == nil || !detail.FinishedAt.Equal(clock.now) || detail.NextAttemptAt != nil || detail.LastErrorMessage != "任务执行连续中断，已达到自动重试上限" {
			t.Fatalf("terminal expiry=%+v", detail)
		}
	}
}

func TestLeaseRecoveryReopensLegacyFalseTerminal(t *testing.T) {
	service, actor, clock := queueFixture(t)
	job := enqueueFake(t, service, actor, "Legacy false terminal", "provider-a")
	claimed, err := service.Claim([]string{"fake"})
	if err != nil || claimed == nil {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	failedAt := clock.now.Add(11 * time.Second)
	if err := service.db.Transaction(func(tx *gorm.DB) error {
		updates := map[string]any{
			"status":             models.JobStatusFailed,
			"last_error_code":    codeQueueWorkerLeaseExpired,
			"last_error_message": "Worker connection was lost; the job will resume from its checkpoint.",
			"finished_at":        failedAt,
			"updated_at":         failedAt,
		}
		releaseLease(updates)
		if err := tx.Model(&models.Job{}).Where("id = ?", job.ID).Updates(updates).Error; err != nil {
			return err
		}
		return tx.Model(&models.JobAttempt{}).
			Where("job_id = ? AND attempt_number = ?", job.ID, claimed.Job.AttemptCount).
			Updates(map[string]any{"status": models.JobStatusFailed, "safe_error_code": codeQueueWorkerLeaseExpired, "safe_error_message": "lease expired", "finished_at": failedAt}).Error
	}); err != nil {
		t.Fatal(err)
	}
	clock.now = failedAt

	if err := service.RecoverExpiredLeases(); err != nil {
		t.Fatal(err)
	}
	detail, err := service.Get(actor, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if detail.Status != models.JobStatusQueued || detail.NextAttemptAt != nil || detail.FinishedAt != nil || detail.LastErrorMessage != "任务执行中断，已重新排队等待恢复" {
		t.Fatalf("legacy detail=%+v", detail)
	}
	var recovered int64
	if err := service.db.Model(&models.JobStatusEvent{}).
		Where("job_id = ? AND event_type = ?", job.ID, "lease.false_terminal_recovered").
		Count(&recovered).Error; err != nil {
		t.Fatal(err)
	}
	if recovered != 1 {
		t.Fatalf("recovery events=%d", recovered)
	}
}

func TestQueueActionResponseIsCheckpointedAndSupersededByNextWait(t *testing.T) {
	service, actor, _ := queueFixture(t)
	job, err := service.Enqueue(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "fake", DisplayName: "Action checkpoint", Payload: map[string]any{"step": 1}})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := service.Claim([]string{"fake"})
	if err != nil || claimed == nil {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	if err := service.Wait(job.ID, claimed.LeaseToken, WaitForAction{ActionType: "import_conflict", Prompt: "Choose", Options: []string{"overwrite", "skip"}, Checkpoint: map[string]any{"stage": "import"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Respond(actor, job.ID, 1, "overwrite", RequestContext{}); err != nil {
		t.Fatal(err)
	}
	claimed, err = service.Claim([]string{"fake"})
	if err != nil || claimed == nil {
		t.Fatalf("reclaim=%+v err=%v", claimed, err)
	}
	if got := checkpointActionResponse(claimed.Job.CheckpointJSON, "import_conflict"); got != "overwrite" {
		t.Fatalf("checkpoint action=%q raw=%s", got, claimed.Job.CheckpointJSON)
	}
	if err := service.Wait(job.ID, claimed.LeaseToken, WaitForAction{ActionType: "import_conflict", Prompt: "Choose again", Options: []string{"overwrite", "skip"}, Checkpoint: map[string]any{"stage": "import"}}); err != nil {
		t.Fatal(err)
	}
	var waiting models.Job
	if err := service.db.First(&waiting, "id = ?", job.ID).Error; err != nil {
		t.Fatal(err)
	}
	if got := checkpointActionResponse(waiting.CheckpointJSON, "import_conflict"); got != "" {
		t.Fatalf("old action response survived new wait: %q raw=%s", got, waiting.CheckpointJSON)
	}
}

func checkpointActionResponse(raw, actionType string) string {
	var checkpoint struct {
		ActionResponse *struct {
			ActionType string `json:"action_type"`
			Value      string `json:"value"`
		} `json:"action_response"`
	}
	if json.Unmarshal([]byte(raw), &checkpoint) != nil || checkpoint.ActionResponse == nil || checkpoint.ActionResponse.ActionType != actionType {
		return ""
	}
	return checkpoint.ActionResponse.Value
}

func TestProviderControlIntentSurvivesClaimLeaseRecovery(t *testing.T) {
	service, actor, clock := queueFixture(t)
	job, err := service.Enqueue(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "download", Provider: models.DownloaderTypeQBittorrent, DisplayName: "Restart-safe cancel", Payload: map[string]any{"download_task_id": "task-id"}})
	if err != nil {
		t.Fatal(err)
	}
	task := models.DownloadTask{ID: "task-id", JobID: job.ID, OwnerID: actor.User.ID, ProviderType: models.DownloaderTypeQBittorrent, ProviderTaskID: "qb-task", Phase: models.DownloadTaskStatusDownloading}
	if err := service.db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	controlled, err := service.Control(actor, job.ID, "cancel", RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	if controlled.Status != models.JobStatusQueued || controlled.InterruptPending != models.JobStatusCancelled {
		t.Fatalf("controlled=%+v", controlled)
	}
	if _, err := service.Control(actor, job.ID, "cancel", RequestContext{}); ErrorCode(err) != CodeQueueStateConflict {
		t.Fatalf("duplicate pending control error=%v", err)
	}
	claimed, err := service.Claim([]string{"download"})
	if err != nil || claimed == nil || claimed.Job.InterruptStatus != models.JobStatusCancelled {
		t.Fatalf("claimed=%+v err=%v", claimed, err)
	}
	clock.now = clock.now.Add(time.Minute)
	if err := service.RecoverExpiredLeases(); err != nil {
		t.Fatal(err)
	}
	recovered, err := service.Get(actor, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.Status != models.JobStatusQueued || recovered.InterruptPending != models.JobStatusCancelled || !recovered.CancellationRequested {
		t.Fatalf("recovered=%+v", recovered)
	}
	reclaimed, err := service.Claim([]string{"download"})
	if err != nil || reclaimed == nil || reclaimed.Job.InterruptStatus != models.JobStatusCancelled {
		t.Fatalf("reclaimed=%+v err=%v", reclaimed, err)
	}
}

func TestRejectedProviderCancelRestoresPreviouslyPausedJob(t *testing.T) {
	service, actor, _ := queueFixture(t)
	job, err := service.Enqueue(EnqueueJobInput{OwnerID: actor.User.ID, JobType: "download", Provider: models.DownloaderTypeQBittorrent, DisplayName: "Paused provider cancel", Payload: map[string]any{"download_task_id": "task-id"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.db.Model(&models.Job{}).Where("id = ?", job.ID).Update("status", models.JobStatusPaused).Error; err != nil {
		t.Fatal(err)
	}
	controlled, err := service.Control(actor, job.ID, "cancel", RequestContext{})
	if err != nil || controlled.Status != models.JobStatusQueued || providerControlOrigin(controlledCheckpoint(t, service, job.ID)) != models.JobStatusPaused {
		t.Fatalf("controlled=%+v err=%v", controlled, err)
	}
	claimed, err := service.Claim([]string{"download"})
	if err != nil || claimed == nil {
		t.Fatalf("claimed=%+v err=%v", claimed, err)
	}
	if err := service.RejectInterrupt(job.ID, claimed.LeaseToken, "cancel", "downloader_control_failed", "provider rejected cancel"); err != nil {
		t.Fatal(err)
	}
	restored, err := service.Get(actor, job.ID)
	if err != nil || restored.Status != models.JobStatusPaused || restored.InterruptPending != "" || restored.CancellationRequested {
		t.Fatalf("restored=%+v err=%v", restored, err)
	}
}

func controlledCheckpoint(t *testing.T, service *QueueService, id string) string {
	t.Helper()
	var job models.Job
	if err := service.db.First(&job, "id = ?", id).Error; err != nil {
		t.Fatal(err)
	}
	return job.CheckpointJSON
}

func TestSchedulerKeepsLeaseAliveWhileWorkerBlocksPastNominalLease(t *testing.T) {
	service, actor, _ := queueFixture(t)
	service.SetClock(realClock{})
	var policy models.QueuePolicy
	if err := service.db.First(&policy, "job_type = ?", "fake").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := service.UpdatePolicy(actor, "fake", policy.Revision, 1, 1, 3, 5, RequestContext{}); err != nil {
		t.Fatal(err)
	}
	job := enqueueFake(t, service, actor, "Slow provider mutation", "provider-a")
	var runs atomic.Int32
	registry := NewWorkerRegistry()
	if err := registry.Register("fake", WorkerFunc(func(ctx context.Context, _ JobRuntime, _ ClaimedJob) WorkerResult {
		runs.Add(1)
		select {
		case <-ctx.Done():
			return WorkerResult{ErrorCode: "unexpected_cancel", ErrorMessage: "worker was cancelled"}
		case <-time.After(6 * time.Second):
			return WorkerResult{}
		}
	})); err != nil {
		t.Fatal(err)
	}
	scheduler := NewScheduler(service, registry, zerolog.Nop())
	scheduler.tick = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	if err := scheduler.Start(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	defer func() { cancel(); scheduler.Close() }()
	service.wake()
	deadline := time.Now().Add(9 * time.Second)
	var detail JobDTO
	var err error
	for time.Now().Before(deadline) {
		detail, err = service.Get(actor, job.ID)
		if err == nil && (detail.Status == models.JobStatusCompleted || detail.Status == models.JobStatusFailed) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || detail.Status != models.JobStatusCompleted || detail.AttemptCount != 1 || runs.Load() != 1 {
		t.Fatalf("detail=%+v runs=%d err=%v", detail, runs.Load(), err)
	}
	var expired int64
	if err := service.db.Model(&models.JobStatusEvent{}).Where("job_id = ? AND event_type = ?", job.ID, "lease.expired").Count(&expired).Error; err != nil {
		t.Fatal(err)
	}
	if expired != 0 {
		t.Fatalf("lease expired %d times", expired)
	}
}

func TestSchedulerCancelsWorkerWhenLeaseRenewalLosesOwnership(t *testing.T) {
	service, actor, _ := queueFixture(t)
	service.SetClock(realClock{})
	var policy models.QueuePolicy
	if err := service.db.First(&policy, "job_type = ?", "fake").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := service.UpdatePolicy(actor, "fake", policy.Revision, 1, 1, 3, 5, RequestContext{}); err != nil {
		t.Fatal(err)
	}
	job := enqueueFake(t, service, actor, "Lost lease", "provider-a")
	claimedCh := make(chan ClaimedJob, 1)
	cancelledCh := make(chan struct{})
	registry := NewWorkerRegistry()
	if err := registry.Register("fake", WorkerFunc(func(ctx context.Context, _ JobRuntime, claimed ClaimedJob) WorkerResult {
		claimedCh <- claimed
		<-ctx.Done()
		close(cancelledCh)
		return WorkerResult{}
	})); err != nil {
		t.Fatal(err)
	}
	scheduler := NewScheduler(service, registry, zerolog.Nop())
	scheduler.tick = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	if err := scheduler.Start(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	defer func() { cancel(); scheduler.Close() }()
	service.wake()
	var claimed ClaimedJob
	select {
	case claimed = <-claimedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("worker was not claimed")
	}
	if err := service.Complete(job.ID, claimed.LeaseToken); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancelledCh:
	case <-time.After(3 * time.Second):
		t.Fatal("worker kept running after definitive lease loss")
	}
}

func TestRunningInterruptKeepsCapacityUntilWorkerAcknowledges(t *testing.T) {
	service, actor, _ := queueFixture(t)
	var policy models.QueuePolicy
	if err := service.db.First(&policy, "job_type = ?", "fake").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := service.UpdatePolicy(actor, "fake", policy.Revision, 1, 1, 3, 10, RequestContext{}); err != nil {
		t.Fatal(err)
	}
	first := enqueueFake(t, service, actor, "Blocking", "provider-a")
	_ = enqueueFake(t, service, actor, "Next", "provider-b")
	claimed, err := service.Claim([]string{"fake"})
	if err != nil || claimed == nil || claimed.Job.ID != first.ID {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	interrupted := make(chan string, 1)
	service.SetInterrupt(func(id, action string) {
		if action != "pause" {
			t.Errorf("action=%q", action)
		}
		interrupted <- id
	})
	detail, err := service.Control(actor, first.ID, "pause", RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	if detail.Status != models.JobStatusRunning || detail.InterruptPending != models.JobStatusPaused || !detail.CancellationRequested {
		t.Fatalf("pending detail=%+v", detail)
	}
	if id := <-interrupted; id != first.ID {
		t.Fatal(id)
	}
	secondClaim, err := service.Claim([]string{"fake"})
	if err != nil {
		t.Fatal(err)
	}
	if secondClaim != nil {
		t.Fatalf("resource/type capacity was freed before ack: %+v", secondClaim)
	}
	if err := service.AcknowledgeInterrupt(first.ID, claimed.LeaseToken); err != nil {
		t.Fatal(err)
	}
	detail, _ = service.Get(actor, first.ID)
	if detail.Status != models.JobStatusPaused || detail.InterruptPending != "" {
		t.Fatalf("ack detail=%+v", detail)
	}
}

func TestRejectInterruptKeepsRunningAndClearsPendingIntent(t *testing.T) {
	service, actor, _ := queueFixture(t)
	job := enqueueFake(t, service, actor, "Provider control", "provider-a")
	claimed, err := service.Claim([]string{"fake"})
	if err != nil || claimed == nil {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	service.SetInterrupt(func(string, string) {})
	if _, err := service.Control(actor, job.ID, "pause", RequestContext{}); err != nil {
		t.Fatal(err)
	}
	if err := service.RejectInterrupt(job.ID, claimed.LeaseToken, "pause", "downloader_control_failed", "下载器未能暂停任务"); err != nil {
		t.Fatal(err)
	}
	detail, err := service.Get(actor, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if detail.Status != models.JobStatusRunning || detail.InterruptPending != "" || detail.CancellationRequested || detail.LastErrorCode != "downloader_control_failed" {
		t.Fatalf("detail=%+v", detail)
	}
}

func TestRejectInterruptRejectsStaleLeaseWithoutClearingPendingIntent(t *testing.T) {
	service, actor, _ := queueFixture(t)
	job := enqueueFake(t, service, actor, "Provider control", "provider-a")
	claimed, err := service.Claim([]string{"fake"})
	if err != nil || claimed == nil {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	service.SetInterrupt(func(string, string) {})
	if _, err := service.Control(actor, job.ID, "pause", RequestContext{}); err != nil {
		t.Fatal(err)
	}
	if err := service.RejectInterrupt(job.ID, "stale-token", "pause", "downloader_control_failed", "下载器未能暂停任务"); ErrorCode(err) != CodeQueueLeaseInvalid {
		t.Fatalf("stale lease=%v", err)
	}
	detail, err := service.Get(actor, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if detail.Status != models.JobStatusRunning || detail.InterruptPending != models.JobStatusPaused || !detail.CancellationRequested || detail.LastErrorCode != "" {
		t.Fatalf("stale rejection changed pending intent: %+v", detail)
	}
	if err := service.RejectInterrupt(job.ID, claimed.LeaseToken, "pause", "downloader_control_failed", "下载器未能暂停任务"); err != nil {
		t.Fatal(err)
	}
}

func TestQueueEventHubScopesOwnersAndThrottlesProgress(t *testing.T) {
	hub := NewQueueEventHub()
	owner := Actor{User: models.User{ID: 1}, Permissions: map[string]struct{}{authz.PermissionJobsReadOwn: {}}}
	other := Actor{User: models.User{ID: 2}, Permissions: map[string]struct{}{authz.PermissionJobsReadOwn: {}}}
	ownerEvents, stopOwner := hub.Subscribe(owner)
	defer stopOwner()
	otherEvents, stopOther := hub.Subscribe(other)
	defer stopOther()
	ownerID := uint(1)
	now := time.Now().UTC()
	hub.Publish(JobEvent{Type: "job.progress", JobID: "one", OwnerID: &ownerID, At: now})
	hub.Publish(JobEvent{Type: "job.progress", JobID: "one", OwnerID: &ownerID, At: now.Add(100 * time.Millisecond)})
	select {
	case <-ownerEvents:
	default:
		t.Fatal("owner did not receive event")
	}
	select {
	case event := <-ownerEvents:
		t.Fatalf("progress was not throttled: %+v", event)
	default:
	}
	select {
	case event := <-otherEvents:
		t.Fatalf("other owner received event: %+v", event)
	default:
	}
}

func TestQueueEventHubBoundsProgressMemoryAndDropsSlowConsumerEvents(t *testing.T) {
	hub := NewQueueEventHub()
	events, stop := hub.Subscribe(Actor{Permissions: map[string]struct{}{authz.PermissionJobsReadAll: {}}})
	now := time.Now().UTC()
	for i := 0; i < 10000; i++ {
		hub.Publish(JobEvent{Type: "job.progress", JobID: fmt.Sprint(i), At: now})
	}
	if len(events) > 32 {
		t.Fatal("unbounded event queue")
	}
	for _, sub := range hub.subscribers {
		if len(sub.lastProgress) > 512 {
			t.Fatal("unbounded progress state")
		}
	}
	stop()
	stop()
	if len(hub.subscribers) != 0 {
		t.Fatal("unsubscribe leaked state")
	}
}

func TestQueueEventHubScopesFollowEventsToFollowReaders(t *testing.T) {
	hub := NewQueueEventHub()
	owner := Actor{User: models.User{ID: 1}, Permissions: map[string]struct{}{authz.PermissionFollowsReadOwn: {}}}
	other := Actor{User: models.User{ID: 2}, Permissions: map[string]struct{}{authz.PermissionFollowsReadOwn: {}}}
	all := Actor{User: models.User{ID: 3}, Permissions: map[string]struct{}{authz.PermissionFollowsReadAll: {}}}
	jobReader := Actor{User: models.User{ID: 1}, Permissions: map[string]struct{}{authz.PermissionJobsReadOwn: {}}}
	ownerEvents, stopOwner := hub.Subscribe(owner)
	defer stopOwner()
	otherEvents, stopOther := hub.Subscribe(other)
	defer stopOther()
	allEvents, stopAll := hub.Subscribe(all)
	defer stopAll()
	jobEvents, stopJobs := hub.Subscribe(jobReader)
	defer stopJobs()
	ownerID := uint(1)
	hub.Publish(JobEvent{Type: "follow.running", JobID: "follow-one", JobType: JobTypeFollowSearch, OwnerID: &ownerID, At: time.Now().UTC()})
	for name, events := range map[string]<-chan JobEvent{"owner": ownerEvents, "all": allEvents} {
		select {
		case event := <-events:
			if event.JobID != "follow-one" {
				t.Fatalf("%s received wrong event: %+v", name, event)
			}
		default:
			t.Fatalf("%s did not receive follow event", name)
		}
	}
	for name, events := range map[string]<-chan JobEvent{"other": otherEvents, "jobs-only": jobEvents} {
		select {
		case event := <-events:
			t.Fatalf("%s received unauthorized follow event: %+v", name, event)
		default:
		}
	}
}

func TestQueueEventHubAllowsTransferReadersOnlyTransferEvents(t *testing.T) {
	hub := NewQueueEventHub()
	owner := Actor{User: models.User{ID: 1}, Permissions: map[string]struct{}{authz.PermissionTransfersReadOwn: {}}}
	all := Actor{User: models.User{ID: 2}, Permissions: map[string]struct{}{authz.PermissionTransfersReadAll: {}}}
	ownerEvents, stopOwner := hub.Subscribe(owner)
	defer stopOwner()
	allEvents, stopAll := hub.Subscribe(all)
	defer stopAll()
	ownerID := uint(1)
	hub.Publish(JobEvent{Type: "job.updated", JobID: "transfer-one", JobType: "transfer", OwnerID: &ownerID, At: time.Now().UTC()})
	hub.Publish(JobEvent{Type: "job.updated", JobID: "download-one", JobType: "download", OwnerID: &ownerID, At: time.Now().UTC()})
	select {
	case event := <-ownerEvents:
		if event.JobID != "transfer-one" {
			t.Fatalf("owner received wrong event: %+v", event)
		}
	default:
		t.Fatal("transfer owner did not receive transfer event")
	}
	select {
	case event := <-ownerEvents:
		t.Fatalf("transfer owner received unrelated job event: %+v", event)
	default:
	}
	select {
	case event := <-allEvents:
		if event.JobID != "transfer-one" {
			t.Fatalf("transfer reader received wrong event: %+v", event)
		}
	default:
		t.Fatal("all-transfer reader did not receive transfer event")
	}
	select {
	case event := <-allEvents:
		t.Fatalf("all-transfer reader received unrelated job event: %+v", event)
	default:
	}
}

func TestQueueResourceFairnessBeyondSixtyFourBlockedJobs(t *testing.T) {
	service, actor, _ := queueFixture(t)
	var policy models.QueuePolicy
	_ = service.db.First(&policy, "job_type = ?", "fake").Error
	_, _ = service.UpdatePolicy(actor, "fake", policy.Revision, 2, 1, 3, 10, RequestContext{})
	blocked := enqueueFake(t, service, actor, "Active A", "provider-a")
	claim, err := service.Claim([]string{"fake"})
	if err != nil || claim.Job.ID != blocked.ID {
		t.Fatal(err)
	}
	for i := 0; i < 65; i++ {
		enqueueFake(t, service, actor, fmt.Sprintf("Blocked %d", i), "provider-a")
	}
	runnable := enqueueFake(t, service, actor, "Runnable B", "provider-b")
	next, err := service.Claim([]string{"fake"})
	if err != nil {
		t.Fatal(err)
	}
	if next == nil || next.Job.ID != runnable.ID {
		t.Fatalf("provider B starved: %+v", next)
	}
}
