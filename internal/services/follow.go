package services

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/authz"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/medialibrary"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	downloadpkg "github.com/yuanjing-hash/OhMyCine-Server/pkg/downloader"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/metadata/tmdb"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/site/builtin"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	JobTypeFollowSearch            = "follow-search"
	CodeFollowNotFound             = "follow_not_found"
	CodeFollowConflict             = "follow_season_conflict"
	CodeFollowRevisionConflict     = "follow_revision_conflict"
	CodeFollowConfigurationInvalid = "follow_configuration_invalid"
)

type FollowSchedule struct {
	Kind    string `json:"kind"`
	Minutes int    `json:"minutes"`
}

type FollowFilters struct {
	AcquisitionPreference string          `json:"acquisition_preference,omitempty"`
	Subtitles             *SubtitlePolicy `json:"subtitles,omitempty"`
	Resolutions           []string        `json:"resolutions"`
	VideoCodecs           []string        `json:"video_codecs"`
	Qualities             []string        `json:"qualities"`
	IncludeKeywords       []string        `json:"include_keywords"`
	ExcludeKeywords       []string        `json:"exclude_keywords"`
	ReleaseGroups         []string        `json:"release_groups"`
	ExcludeReleaseGroups  []string        `json:"exclude_release_groups"`
	MinSeeders            int             `json:"min_seeders"`
	MaxAgeHours           *int            `json:"max_age_hours"`
	MinSizeBytes          *int64          `json:"min_size_bytes"`
	MaxSizeBytes          *int64          `json:"max_size_bytes"`
}

type FollowExecutionSnapshot struct {
	Version            int            `json:"version"`
	RoutingPolicy      string         `json:"routing_policy,omitempty"`
	Seasons            []int          `json:"seasons"`
	SiteIDs            []uint         `json:"site_ids"`
	DownloaderID       string         `json:"downloader_id,omitempty"`
	MediaLibraryID     uint           `json:"media_library_id"`
	Schedule           FollowSchedule `json:"schedule"`
	Filters            FollowFilters  `json:"filters"`
	MaxResourcesPerRun int            `json:"max_resources_per_run"`
	DownloadPriority   int            `json:"download_priority"`
}

type FollowOption struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Type         string `json:"type"`
	ConnectionID *uint  `json:"connection_id,omitempty"`
}
type FollowSiteOption struct {
	ID       uint   `json:"id"`
	Name     string `json:"name"`
	SiteType string `json:"site_type"`
}
type FollowLibraryOption struct {
	ID           uint   `json:"id"`
	Name         string `json:"name"`
	StorageType  string `json:"storage_type"`
	ConnectionID *uint  `json:"connection_id,omitempty"`
}

type FollowDefaults struct {
	PolicyDefaultsRevision uint64                  `json:"policy_defaults_revision"`
	Snapshot               FollowExecutionSnapshot `json:"snapshot"`
	Sites                  []FollowSiteOption      `json:"sites"`
	Downloaders            []FollowOption          `json:"downloaders"`
	MediaLibraries         []FollowLibraryOption   `json:"media_libraries"`
	SubscribedSeasons      []int                   `json:"subscribed_seasons"`
	Coverage               MediaCoverage           `json:"coverage"`
	UnavailableReason      string                  `json:"unavailable_reason,omitempty"`
}

type CreateFollowInput struct {
	TMDBID    int64                   `json:"tmdb_id"`
	Title     string                  `json:"title"`
	Year      *int                    `json:"year,omitempty"`
	PosterRef string                  `json:"poster_ref,omitempty"`
	Snapshot  FollowExecutionSnapshot `json:"snapshot"`
}

type UpdateFollowInput struct {
	Revision uint64                  `json:"revision"`
	Snapshot FollowExecutionSnapshot `json:"snapshot"`
}

type FollowSummary struct {
	CaughtUp         bool                    `json:"caught_up"`
	Wait             *FollowWait             `json:"wait,omitempty"`
	ID               string                  `json:"id"`
	OwnerID          uint                    `json:"owner_id"`
	OwnerName        string                  `json:"owner_name,omitempty"`
	MediaType        string                  `json:"media_type"`
	TMDBID           int64                   `json:"tmdb_id"`
	Title            string                  `json:"title"`
	Year             *int                    `json:"year,omitempty"`
	PosterRef        string                  `json:"poster_ref,omitempty"`
	Status           string                  `json:"status"`
	Revision         uint64                  `json:"revision"`
	Snapshot         FollowExecutionSnapshot `json:"snapshot"`
	ProgressTarget   int                     `json:"progress_target"`
	ProgressPresent  int                     `json:"progress_present"`
	ProgressMissing  int                     `json:"progress_missing"`
	LastRunID        *string                 `json:"last_run_id,omitempty"`
	LastRun          *FollowRunSummary       `json:"last_run,omitempty"`
	LastRunAt        *time.Time              `json:"last_run_at,omitempty"`
	NextRunAt        *time.Time              `json:"next_run_at,omitempty"`
	LastErrorCode    string                  `json:"last_error_code"`
	LastErrorMessage string                  `json:"last_error_message"`
	CreatedAt        time.Time               `json:"created_at"`
	UpdatedAt        time.Time               `json:"updated_at"`
}

type FollowPage struct {
	List     []FollowSummary `json:"list"`
	Total    int64           `json:"total"`
	Page     int             `json:"page"`
	PageSize int             `json:"page_size"`
}
type FollowRunSummary struct {
	Wait                 *FollowWait    `json:"wait,omitempty"`
	ID                   string         `json:"id"`
	JobID                string         `json:"job_id"`
	Trigger              string         `json:"trigger"`
	Status               string         `json:"status"`
	SubscriptionRevision uint64         `json:"subscription_revision"`
	SearchedNamesCount   int            `json:"searched_names_count"`
	Candidates           int            `json:"candidates"`
	Selected             int            `json:"selected"`
	FilterSummary        map[string]int `json:"filter_summary"`
	ErrorCode            string         `json:"error_code"`
	ErrorMessage         string         `json:"error_message"`
	StartedAt            *time.Time     `json:"started_at,omitempty"`
	FinishedAt           *time.Time     `json:"finished_at,omitempty"`
	CreatedAt            time.Time      `json:"created_at"`
}

type followJobPayload struct {
	RunID                string `json:"run_id"`
	SubscriptionID       string `json:"subscription_id"`
	SubscriptionRevision uint64 `json:"subscription_revision"`
	Trigger              string `json:"trigger"`
}

type FollowService struct {
	log           zerolog.Logger
	db            *gorm.DB
	audit         *AuditService
	queue         *QueueService
	coverage      *MediaCoverageService
	authorization *AuthorizationService
	downloads     *DownloadService
	now           func() time.Time
	cancel        context.CancelFunc
	wg            sync.WaitGroup
}

func NewFollowService(db *gorm.DB, audit *AuditService, queue *QueueService, coverage *MediaCoverageService, authorization *AuthorizationService) *FollowService {
	return &FollowService{db: db, audit: audit, queue: queue, coverage: coverage, authorization: authorization, log: zerolog.Nop(), now: func() time.Time { return time.Now().UTC() }}
}

// SetLogger is optional for existing service consumers and local fixtures.
func (s *FollowService) SetLogger(log zerolog.Logger) { s.log = log }

func (s *FollowService) SetDownloadService(downloads *DownloadService) { s.downloads = downloads }

func (s *FollowService) Start(parent context.Context) error {
	if s.cancel != nil {
		return errors.New("follow scheduler already started")
	}
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		_ = s.EnqueueDue(ctx, 100)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = s.EnqueueDue(ctx, 100)
			}
		}
	}()
	return nil
}
func (s *FollowService) Close() {
	if s.cancel != nil {
		s.cancel()
		s.wg.Wait()
		s.cancel = nil
	}
}

func (s *FollowService) publish(eventType string, ownerID uint, jobID, status string) {
	if s.queue != nil && s.queue.events != nil {
		owner := ownerID
		s.queue.events.Publish(JobEvent{Type: eventType, JobID: jobID, JobType: JobTypeFollowSearch, OwnerID: &owner, Status: status, At: s.now()})
	}
}

func (s *FollowService) Defaults(ctx context.Context, actor Actor, tmdbID int64) (FollowDefaults, error) {
	canConfigure := actor.Can(authz.PermissionFollowsCreate) || actor.Can(authz.PermissionFollowsUpdateOwn) || actor.Can(authz.PermissionFollowsUpdateAll)
	if !canConfigure || !actor.Can(authz.PermissionDownloadsCreate) {
		return FollowDefaults{}, appError(CodePermissionDenied, "无权创建订阅", nil)
	}
	coverage, err := s.coverage.Coverage(ctx, actor, "tv", tmdbID)
	if err != nil {
		return FollowDefaults{}, err
	}
	var sites []models.Site
	if err := s.db.Where("enabled = ?", true).Order("priority,id").Find(&sites).Error; err != nil {
		return FollowDefaults{}, err
	}
	var downloaders []models.Downloader
	if err := s.db.Where("enabled = ?", true).Order("sort_order,id").Find(&downloaders).Error; err != nil {
		return FollowDefaults{}, err
	}
	var libraries []models.MediaLibrary
	if err := s.db.Where("enabled = ?", true).Order("sort_order,id").Find(&libraries).Error; err != nil {
		return FollowDefaults{}, err
	}
	result := FollowDefaults{Coverage: coverage, Sites: []FollowSiteOption{}, Downloaders: []FollowOption{}, MediaLibraries: []FollowLibraryOption{}, SubscribedSeasons: []int{}}
	if err := s.db.Model(&models.FollowSubscriptionSeason{}).Where("owner_id = ? AND tmdb_id = ?", actor.User.ID, tmdbID).Order("season_number").Pluck("season_number", &result.SubscribedSeasons).Error; err != nil {
		return FollowDefaults{}, err
	}
	authorizedSites := make([]models.Site, 0, len(sites))
	for _, item := range sites {
		if !actor.CanResource(authz.PermissionDiscoveryRead, models.AuthorizationResourceSite, uintID(item.ID)) {
			continue
		}
		definition, found := builtin.DefinitionForKey(item.Kind)
		source, sourceErr := routeSourceForSite(item)
		if sourceErr != nil {
			continue
		}
		siteType := definition.SiteType
		if !found && source == RouteSourceBT {
			if item.LastHealthStatus != "healthy" {
				continue
			}
			// A derived healthy Site can outlive its plugin/connection. Reuse
			// the resource gateway's current lifecycle check before offering it.
			if pluginID, _, err := (&PluginRepositoryService{db: s.db}).ResourceProvenance(item.PluginConnectionID); err != nil || pluginID != item.PluginID {
				continue
			}
			siteType = "bt_resource"
		}
		authorizedSites = append(authorizedSites, item)
		result.Sites = append(result.Sites, FollowSiteOption{ID: item.ID, Name: item.Name, SiteType: siteType})
	}
	authorizedDownloaders := make([]models.Downloader, 0, len(downloaders))
	for _, item := range downloaders {
		if !canUseDownloader(actor, item) {
			continue
		}
		var connectionID *uint
		if item.StorageID != nil {
			var storage models.Storage
			if s.db.Select("connection_id").First(&storage, *item.StorageID).Error == nil {
				connectionID = storage.ConnectionID
			}
		}
		authorizedDownloaders = append(authorizedDownloaders, item)
		result.Downloaders = append(result.Downloaders, FollowOption{ID: item.ID, Name: item.Name, Type: item.Type, ConnectionID: connectionID})
	}
	authorizedLibraries := make([]models.MediaLibrary, 0, len(libraries))
	for _, item := range libraries {
		if !actor.CanResource(authz.PermissionDownloadsCreate, models.AuthorizationResourceMediaLibrary, uintID(item.ID)) || !actor.CanResource(authz.PermissionMediaLibrariesRead, models.AuthorizationResourceMediaLibrary, uintID(item.ID)) {
			continue
		}
		var storage models.Storage
		if s.db.Select("type", "connection_id", "enabled").First(&storage, item.StorageID).Error == nil && storage.Enabled {
			authorizedLibraries = append(authorizedLibraries, item)
			result.MediaLibraries = append(result.MediaLibraries, FollowLibraryOption{ID: item.ID, Name: item.Name, StorageType: storage.Type, ConnectionID: storage.ConnectionID})
		}
	}
	result.Snapshot.Version = 2
	result.Snapshot.RoutingPolicy = "source_priority"
	result.Snapshot.Schedule = FollowSchedule{Kind: "interval", Minutes: 360}
	result.Snapshot.MaxResourcesPerRun = 3
	result.Snapshot.Filters = FollowFilters{Resolutions: []string{}, VideoCodecs: []string{}, Qualities: []string{}, IncludeKeywords: []string{}, ExcludeKeywords: []string{}, ReleaseGroups: []string{}, ExcludeReleaseGroups: []string{}, MinSeeders: 1}
	policyDefaults, err := s.policyDefaults(ctx)
	if err != nil {
		return FollowDefaults{}, err
	}
	result.PolicyDefaultsRevision = policyDefaults.Revision
	result.Snapshot.Filters.Subtitles = &policyDefaults.Subtitles
	result.Snapshot.Filters.AcquisitionPreference = policyDefaults.AcquisitionPreference
	type routeChoices struct {
		source       string
		byDownloader map[string]map[uint]SourceRouteChoice
	}
	choicesBySite := make(map[uint]routeChoices, len(authorizedSites))
	if s.downloads != nil {
		for _, site := range authorizedSites {
			recommendation, routeErr := s.downloads.RecommendSourceRoute(ctx, actor, site.ID, nil)
			if routeErr != nil {
				continue
			}
			choices := routeChoices{source: recommendation.SourceKind, byDownloader: make(map[string]map[uint]SourceRouteChoice)}
			for _, choice := range recommendation.Choices {
				if choices.byDownloader[choice.DownloaderID] == nil {
					choices.byDownloader[choice.DownloaderID] = make(map[uint]SourceRouteChoice)
				}
				choices.byDownloader[choice.DownloaderID][choice.MediaLibraryID] = choice
			}
			choicesBySite[site.ID] = choices
		}
	}
	foundTuple := false
	for _, library := range authorizedLibraries {
		compatibleSiteIDs := make([]uint, 0, len(authorizedSites))
		for _, site := range authorizedSites {
			if s.downloads != nil {
				choices, ok := choicesBySite[site.ID]
				if ok && recommendedSourceRoute(choices.source, []models.MediaLibrary{library}, authorizedDownloaders, choices.byDownloader) != nil {
					compatibleSiteIDs = append(compatibleSiteIDs, site.ID)
				}
			} else {
				for _, downloader := range authorizedDownloaders {
					if s.validateFollowRoute(ctx, downloader, library, []models.Site{site}) == nil {
						compatibleSiteIDs = append(compatibleSiteIDs, site.ID)
						break
					}
				}
			}
		}
		if len(compatibleSiteIDs) == 0 {
			continue
		}
		result.Snapshot.MediaLibraryID = library.ID
		result.Snapshot.SiteIDs = compatibleSiteIDs
		foundTuple = true
		break
	}
	if !foundTuple {
		result.UnavailableReason = "没有可用的站点、下载器与目标媒体库组合；115 下载器不能接收 PT，跨数据源路线还需要可用的 Server 暂存与写入能力"
	}
	return result, nil
}

func (s *FollowService) Create(ctx context.Context, actor Actor, input CreateFollowInput, request RequestContext) (FollowSummary, error) {
	if !actor.Can(authz.PermissionFollowsCreate) || !actor.Can(authz.PermissionDownloadsCreate) {
		return FollowSummary{}, appError(CodePermissionDenied, "无权创建订阅", nil)
	}
	if input.TMDBID <= 0 {
		return FollowSummary{}, appError(CodeInvalidRequest, "订阅媒体身份无效", nil)
	}
	if err := requireSourceAwareFollowWrite(input.Snapshot); err != nil {
		return FollowSummary{}, err
	}
	coverage, err := s.coverage.Coverage(ctx, actor, "tv", input.TMDBID)
	if err != nil {
		return FollowSummary{}, err
	}
	snapshot, raw, err := s.validateSnapshot(actor, input.TMDBID, input.Snapshot)
	if err != nil {
		return FollowSummary{}, err
	}
	if err := validateFollowSeasons(coverage, snapshot.Seasons); err != nil {
		return FollowSummary{}, err
	}
	title := strings.Join(strings.Fields(input.Title), " ")
	if title == "" {
		title = coverage.Title
	}
	if len([]rune(title)) > 256 {
		return FollowSummary{}, appError(CodeInvalidRequest, "订阅标题过长", nil)
	}
	if err := validatePublicText(title); err != nil {
		return FollowSummary{}, appError(CodeInvalidRequest, "订阅标题包含不安全内容", err)
	}
	poster := strings.TrimSpace(input.PosterRef)
	if poster != "" && (!strings.HasPrefix(poster, "/api/v1/discovery/images/") || len(poster) > 1024) {
		return FollowSummary{}, appError(CodeInvalidRequest, "订阅海报引用无效", nil)
	}
	now := s.now()
	next := now
	record := models.FollowSubscription{ID: uuid.NewString(), OwnerID: actor.User.ID, MediaType: "tv", TMDBID: input.TMDBID, Title: title, Year: input.Year, PosterRef: poster, Status: models.FollowStatusActive, Revision: 1, ExecutionSnapshotJSON: string(raw), NextRunAt: &next, CreatedAt: now, UpdatedAt: now}
	err = s.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&record).Error; err != nil {
			return followConstraintError(err)
		}
		for _, season := range snapshot.Seasons {
			if err := tx.Create(&models.FollowSubscriptionSeason{SubscriptionID: record.ID, OwnerID: record.OwnerID, TMDBID: record.TMDBID, SeasonNumber: season, Special: season == 0}).Error; err != nil {
				return followConstraintError(err)
			}
		}
		if err := syncFollowUnifiedSchedule(tx, record, true, now); err != nil {
			return err
		}
		return s.audit.Record(tx, &actor.User.ID, "follow.create", "follow", record.ID, "success", map[string]any{"revision": 1, "season_count": len(snapshot.Seasons)}, request)
	})
	if err != nil {
		return FollowSummary{}, err
	}
	_, _ = s.enqueueRecord(ctx, record, "created")
	return s.getSummary(record.ID)
}

func (s *FollowService) List(actor Actor, page, pageSize int, status string) (FollowPage, error) {
	if !actor.Can(authz.PermissionFollowsReadOwn) && !actor.Can(authz.PermissionFollowsReadAll) {
		return FollowPage{}, appError(CodePermissionDenied, "无权查看订阅", nil)
	}
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 30
	}
	if pageSize > 100 {
		pageSize = 100
	}
	query := s.db.Model(&models.FollowSubscription{})
	if !actor.Can(authz.PermissionFollowsReadAll) {
		query = query.Where("owner_id = ?", actor.User.ID)
	}
	// Older completed rows still have a next check: they meant only caught up.
	// Resolve their terminal state from current local facts before pagination.
	finished := []string{}
	finishedIDs := make(map[string]bool)
	if status == "current" || status == models.FollowStatusCompleted {
		var legacy []models.FollowSubscription
		if err := query.Session(&gorm.Session{}).Where("status = ? AND next_run_at IS NOT NULL", models.FollowStatusCompleted).Order("id").Limit(1000).Find(&legacy).Error; err != nil {
			return FollowPage{}, err
		}
		for id, metadata := range s.catalogMetadata(actor, legacy) {
			if metadata.finished {
				finished = append(finished, id)
				finishedIDs[id] = true
			}
		}
	}
	if status == "current" {
		query = query.Where("status <> ? OR next_run_at IS NOT NULL", models.FollowStatusCompleted)
		if len(finished) > 0 {
			query = query.Where("id NOT IN ?", finished)
		}
	} else if status == models.FollowStatusCompleted {
		query = query.Where("status = ?", models.FollowStatusCompleted)
		if len(finished) > 0 {
			query = query.Where("next_run_at IS NULL OR id IN ?", finished)
		} else {
			query = query.Where("next_run_at IS NULL")
		}
	} else if status != "" {
		query = query.Where("status = ?", status)
	}
	var total int64
	if err := query.Count(&total).Error; err != nil {
		return FollowPage{}, err
	}
	var rows []models.FollowSubscription
	if err := query.Order("updated_at DESC,id").Offset((page - 1) * pageSize).Limit(pageSize).Find(&rows).Error; err != nil {
		return FollowPage{}, err
	}
	list := make([]FollowSummary, 0, len(rows))
	for _, row := range rows {
		item, err := followSummaryForActor(actor, row)
		if err != nil {
			return FollowPage{}, err
		}
		list = append(list, item)
	}
	metadata := s.catalogMetadata(actor, rows)
	if status == "current" || status == models.FollowStatusCompleted {
		for _, row := range rows {
			observed := metadata[row.ID]
			observed.finished = finishedIDs[row.ID]
			metadata[row.ID] = observed
		}
	}
	projectFollowCatalogMetadata(rows, list, metadata)
	if err := s.projectOwnerNames(list); err != nil {
		return FollowPage{}, err
	}
	if err := s.projectCurrentRuns(actor, rows, list); err != nil {
		return FollowPage{}, err
	}
	return FollowPage{List: list, Total: total, Page: page, PageSize: pageSize}, nil
}

func (s *FollowService) Get(actor Actor, id string) (FollowSummary, error) {
	record, err := s.load(actor, id, "read")
	if err != nil {
		return FollowSummary{}, err
	}
	item, err := followSummaryForActor(actor, record)
	if err != nil {
		return item, err
	}
	items := []FollowSummary{item}
	projectFollowCatalogMetadata([]models.FollowSubscription{record}, items, s.catalogMetadata(actor, []models.FollowSubscription{record}))
	if err = s.projectOwnerNames(items); err != nil {
		return FollowSummary{}, err
	}
	if err = s.projectCurrentRuns(actor, []models.FollowSubscription{record}, items); err != nil {
		return FollowSummary{}, err
	}
	return items[0], nil
}

func (s *FollowService) Update(ctx context.Context, actor Actor, id string, input UpdateFollowInput, request RequestContext) (FollowSummary, error) {
	record, err := s.load(actor, id, "update")
	if err != nil {
		return FollowSummary{}, err
	}
	if err := requireSourceAwareFollowWrite(input.Snapshot); err != nil {
		return FollowSummary{}, err
	}
	snapshot, raw, err := s.validateSnapshot(actor, record.TMDBID, input.Snapshot)
	if err != nil {
		return FollowSummary{}, err
	}
	coverage, err := s.coverage.Coverage(ctx, actor, "tv", record.TMDBID)
	if err != nil {
		return FollowSummary{}, err
	}
	if err := validateFollowSeasons(coverage, snapshot.Seasons); err != nil {
		return FollowSummary{}, err
	}
	now := s.now()
	next := now.Add(time.Duration(snapshot.Schedule.Minutes) * time.Minute)
	updates := map[string]any{
		"execution_snapshot_json": string(raw),
		"revision":                input.Revision + 1,
		"next_run_at":             next,
		"last_error_code":         "",
		"last_error_message":      "",
		"updated_at":              now,
	}
	if record.Status == models.FollowStatusBlocked {
		updates["status"] = models.FollowStatusActive
		updates["next_run_at"] = now
	}
	err = s.db.Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&models.FollowSubscription{}).Where("id = ? AND revision = ?", id, input.Revision).Updates(updates)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return appError(CodeFollowRevisionConflict, "订阅已被修改，请刷新后重试", nil)
		}
		if err := tx.Where("subscription_id = ?", id).Delete(&models.FollowSubscriptionSeason{}).Error; err != nil {
			return err
		}
		for _, season := range snapshot.Seasons {
			if err := tx.Create(&models.FollowSubscriptionSeason{SubscriptionID: id, OwnerID: record.OwnerID, TMDBID: record.TMDBID, SeasonNumber: season, Special: season == 0}).Error; err != nil {
				return followConstraintError(err)
			}
		}
		updatedRecord := record
		updatedRecord.ExecutionSnapshotJSON = string(raw)
		updatedRecord.Revision = input.Revision + 1
		updatedRecord.UpdatedAt = now
		if record.Status == models.FollowStatusBlocked {
			updatedRecord.Status = models.FollowStatusActive
		}
		if err := syncFollowUnifiedSchedule(tx, updatedRecord, true, now); err != nil {
			return err
		}
		return s.audit.Record(tx, &actor.User.ID, "follow.update", "follow", id, "success", map[string]any{"revision": input.Revision + 1, "season_count": len(snapshot.Seasons)}, request)
	})
	if err != nil {
		return FollowSummary{}, err
	}
	return s.getSummary(id)
}

func (s *FollowService) SetPaused(actor Actor, id string, paused bool, request RequestContext) (FollowSummary, error) {
	record, err := s.load(actor, id, "update")
	if err != nil {
		return FollowSummary{}, err
	}
	status := models.FollowStatusActive
	action := "follow.resume"
	if paused {
		status = models.FollowStatusPaused
		action = "follow.pause"
	}
	now := s.now()
	updates := map[string]any{"status": status, "updated_at": now, "last_error_code": "", "last_error_message": "", "lifecycle_revision": gorm.Expr("lifecycle_revision + 1")}
	if !paused {
		updates["next_run_at"] = now
	}
	if err := s.db.Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&models.FollowSubscription{}).Where("id = ? AND status <> ?", id, status).Updates(updates)
		if result.Error != nil {
			return result.Error
		}
		updatedRecord := record
		updatedRecord.Status = status
		updatedRecord.UpdatedAt = now
		if err := syncFollowUnifiedSchedule(tx, updatedRecord, true, now); err != nil {
			return err
		}
		return s.audit.Record(tx, &actor.User.ID, action, "follow", id, "success", map[string]any{"revision": record.Revision, "changed": result.RowsAffected == 1}, request)
	}); err != nil {
		return FollowSummary{}, err
	}
	var updated models.FollowSubscription
	if err := s.db.First(&updated, "id = ?", id).Error; err != nil {
		return FollowSummary{}, err
	}
	item, err := followSummaryForActor(actor, updated)
	if err != nil {
		return FollowSummary{}, err
	}
	items := []FollowSummary{item}
	if err = s.projectOwnerNames(items); err != nil {
		return FollowSummary{}, err
	}
	return items[0], nil
}

func (s *FollowService) Delete(actor Actor, id string, request RequestContext) error {
	record, err := s.load(actor, id, "delete")
	if err != nil {
		return err
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("managed_key = ?", managedScheduleKey("follow_search", "follow", id)).Delete(&models.ScheduleDefinition{}).Error; err != nil {
			return err
		}
		if err := tx.Delete(&models.FollowSubscription{}, "id = ?", id).Error; err != nil {
			return err
		}
		return s.audit.Record(tx, &actor.User.ID, "follow.delete", "follow", id, "success", map[string]any{"owner_id": record.OwnerID, "revision": record.Revision}, request)
	})
}

func (s *FollowService) Runs(actor Actor, id string) ([]FollowRunSummary, error) {
	record, err := s.load(actor, id, "read")
	if err != nil {
		return nil, err
	}
	var rows []models.FollowRun
	if err := s.db.Where("subscription_id = ? AND history_cleared_at IS NULL", id).Order("created_at DESC").Limit(100).Find(&rows).Error; err != nil {
		return nil, err
	}
	result := make([]FollowRunSummary, 0, len(rows))
	for _, row := range rows {
		summary, _ := followRunSummaryForActor(actor, record.OwnerID, row, s.now())
		result = append(result, summary)
	}
	return result, nil
}

func followRunSummaryForActor(actor Actor, ownerID uint, row models.FollowRun, now time.Time) (FollowRunSummary, bool) {
	counts := map[string]int{}
	_ = json.Unmarshal([]byte(row.FilterSummaryJSON), &counts)
	var snapshot FollowExecutionSnapshot
	visible := row.OwnerID == ownerID && json.Unmarshal([]byte(row.ExecutionSnapshotJSON), &snapshot) == nil
	access := jobResourceAccess{LibraryID: snapshot.MediaLibraryID, SiteIDs: snapshot.SiteIDs}
	visible = visible && access.visible(actor)
	var wait *FollowWait
	if visible {
		wait = followRunWait(row, now)
	} else {
		row.ErrorMessage = ""
	}
	return FollowRunSummary{
		Wait: wait, ID: row.ID, JobID: row.JobID, Trigger: row.Trigger, Status: row.Status,
		SubscriptionRevision: row.SubscriptionRevision, SearchedNamesCount: row.SearchedNamesCount,
		Candidates: row.Candidates, Selected: row.Selected, FilterSummary: counts, ErrorCode: row.ErrorCode,
		ErrorMessage: row.ErrorMessage, StartedAt: row.StartedAt, FinishedAt: row.FinishedAt, CreatedAt: row.CreatedAt,
	}, visible
}

func (s *FollowService) Enqueue(ctx context.Context, actor Actor, id, trigger string, request RequestContext) (string, error) {
	record, err := s.load(actor, id, "execute")
	if err != nil {
		return "", err
	}
	if record.Status == models.FollowStatusPaused {
		return "", appError(CodeConflict, "已暂停的订阅不能立即搜索", nil)
	}
	if trigger != "manual" && record.Status == models.FollowStatusCompleted && record.NextRunAt == nil {
		return "", nil
	}
	var snapshot FollowExecutionSnapshot
	if err := json.Unmarshal([]byte(record.ExecutionSnapshotJSON), &snapshot); err != nil {
		return "", appError(CodeFollowConfigurationInvalid, "订阅配置快照无效", err)
	}
	// Execution is a control permission. Preserve its existing independence
	// from read/create functions while applying the caller's resource limits.
	libraryID := uintID(snapshot.MediaLibraryID)
	if !actor.ResourceAccessAllows(models.ResourceAccessScopeLibraryRead, libraryID) || !actor.ResourceAccessAllows(models.ResourceAccessScopeLibraryIngest, libraryID) || explicitResourceDeny(actor, authz.PermissionMediaLibrariesRead, models.AuthorizationResourceMediaLibrary, libraryID) || explicitResourceDeny(actor, authz.PermissionDownloadsCreate, models.AuthorizationResourceMediaLibrary, libraryID) {
		return "", appError(CodePermissionDenied, "当前资源权限不允许执行这个订阅", nil)
	}
	siteIDs := make([]uint, 0, len(snapshot.SiteIDs))
	for _, siteID := range snapshot.SiteIDs {
		id := uintID(siteID)
		if actor.ResourceAccessAllows(models.ResourceAccessScopeSiteSearch, id) && !explicitResourceDeny(actor, authz.PermissionDiscoveryRead, models.AuthorizationResourceSite, id) {
			siteIDs = append(siteIDs, siteID)
		}
	}
	if len(siteIDs) == 0 {
		return "", appError(CodePermissionDenied, "订阅没有当前允许搜索的站点", nil)
	}
	if len(siteIDs) != len(snapshot.SiteIDs) {
		snapshot.SiteIDs = siteIDs
		raw, err := json.Marshal(snapshot)
		if err != nil {
			return "", err
		}
		record.ExecutionSnapshotJSON = string(raw)
	}
	jobID, err := s.enqueueRecord(ctx, record, trigger)
	if err != nil {
		return "", err
	}
	if trigger == "manual" {
		if err := s.audit.Record(s.db, &actor.User.ID, "follow.search", "follow", record.ID, "success", map[string]any{"revision": record.Revision, "job_id": jobID}, request); err != nil {
			return "", err
		}
	}
	return jobID, nil
}

func (s *FollowService) EnqueueDue(ctx context.Context, limit int) error {
	if limit < 1 || limit > 500 {
		limit = 100
	}
	now := s.now()
	var cursorTime time.Time
	var cursorID string
	for {
		var rows []models.FollowSubscription
		query := s.db.WithContext(ctx).Where("status IN ? AND next_run_at IS NOT NULL AND next_run_at <= ?", []string{models.FollowStatusActive, models.FollowStatusCompleted}, now)
		if cursorID != "" {
			query = query.Where("next_run_at > ? OR (next_run_at = ? AND id > ?)", cursorTime, cursorTime, cursorID)
		}
		if err := query.Order("next_run_at,id").Limit(limit).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		cursorTime, cursorID = *rows[len(rows)-1].NextRunAt, rows[len(rows)-1].ID
		for _, record := range rows {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			_, _ = s.enqueueRecord(ctx, record, "scheduled")
		}
		if len(rows) < limit {
			return nil
		}
	}
}

func (s *FollowService) enqueueRecord(_ context.Context, record models.FollowSubscription, trigger string) (string, error) {
	if trigger != "manual" {
		blocked, err := followReadinessBlocked(s.db, record.ID)
		if err != nil {
			return "", err
		}
		if blocked {
			return "", nil
		}
	}
	if trigger != "manual" && trigger != "created" {
		trigger = "scheduled"
	}
	resource := "follow:" + record.ID
	var existing models.Job
	if err := s.db.Where("job_type = ? AND resource_key = ? AND coalescing_key = ? AND status IN ?", JobTypeFollowSearch, resource, "search", activeJobStatuses()).First(&existing).Error; err == nil {
		return existing.ID, nil
	} else if err != gorm.ErrRecordNotFound {
		return "", err
	}
	runID := uuid.NewString()
	payload := followJobPayload{RunID: runID, SubscriptionID: record.ID, SubscriptionRevision: record.Revision, Trigger: trigger}
	now := s.now()
	priority := 0
	var snapshot FollowExecutionSnapshot
	if json.Unmarshal([]byte(record.ExecutionSnapshotJSON), &snapshot) == nil {
		priority = snapshot.DownloadPriority / 20
		if priority > 5 {
			priority = 5
		}
		if priority < -5 {
			priority = -5
		}
	}
	job, err := s.queue.EnqueueWith(EnqueueJobInput{OwnerID: record.OwnerID, JobType: JobTypeFollowSearch, Priority: priority, DisplayName: "自动追更 · " + record.Title, Provider: "follow", ResourceKey: resource, CoalescingKey: "search", Payload: payload}, func(tx *gorm.DB, job models.Job) error {
		return tx.Create(&models.FollowRun{ID: runID, SubscriptionID: record.ID, OwnerID: record.OwnerID, SubscriptionRevision: record.Revision, LifecycleRevision: record.LifecycleRevision, ExecutionSnapshotJSON: record.ExecutionSnapshotJSON, JobID: job.ID, Trigger: trigger, Status: models.FollowRunQueued, MissingSnapshotJSON: "[]", FilterSummaryJSON: "{}", CreatedAt: now, UpdatedAt: now}).Error
	})
	if err != nil {
		return "", err
	}
	var count int64
	_ = s.db.Model(&models.FollowRun{}).Where("id = ?", runID).Count(&count).Error
	if count == 0 {
		return job.ID, nil
	}
	return job.ID, nil
}

func (s *FollowService) load(actor Actor, id, action string) (models.FollowSubscription, error) {
	var record models.FollowSubscription
	if err := s.db.First(&record, "id = ?", strings.TrimSpace(id)).Error; err != nil {
		if err == gorm.ErrRecordNotFound {
			return record, appError(CodeFollowNotFound, "订阅不存在", err)
		}
		return record, err
	}
	own := record.OwnerID == actor.User.ID
	allowed := false
	switch action {
	case "read":
		allowed = actor.Can(authz.PermissionFollowsReadAll) || (own && actor.Can(authz.PermissionFollowsReadOwn))
	case "update":
		allowed = actor.Can(authz.PermissionFollowsUpdateAll) || (own && actor.Can(authz.PermissionFollowsUpdateOwn))
	case "delete":
		allowed = actor.Can(authz.PermissionFollowsDeleteAll) || (own && actor.Can(authz.PermissionFollowsDeleteOwn))
	case "execute":
		allowed = actor.Can(authz.PermissionFollowsExecuteAll) || (own && actor.Can(authz.PermissionFollowsExecuteOwn))
	}
	if !allowed {
		return record, appError(CodePermissionDenied, "无权操作该订阅", nil)
	}
	return record, nil
}

func (s *FollowService) validateSnapshot(actor Actor, tmdbID int64, input FollowExecutionSnapshot) (FollowExecutionSnapshot, []byte, error) {
	return s.validateSnapshotWithRoutes(actor, tmdbID, input, true)
}

func (s *FollowService) validateSnapshotWithRoutes(actor Actor, tmdbID int64, input FollowExecutionSnapshot, requireRoutes bool) (FollowExecutionSnapshot, []byte, error) {
	if !actor.Can(authz.PermissionDownloadsCreate) || !actor.Can(authz.PermissionMediaLibrariesRead) || !actor.Can(authz.PermissionDiscoveryRead) {
		return input, nil, appError(CodePermissionDenied, "订阅执行权限不足", nil)
	}
	input = normalizeFollowExecutionSnapshot(input)
	if input.Schedule.Kind == "" {
		input.Schedule.Kind = "interval"
	}
	if input.Schedule.Kind != "interval" || input.Schedule.Minutes < 30 || input.Schedule.Minutes > 10080 || input.MediaLibraryID == 0 || input.MaxResourcesPerRun < 1 || input.MaxResourcesPerRun > 10 || input.DownloadPriority < -100 || input.DownloadPriority > 100 {
		return input, nil, appError(CodeFollowConfigurationInvalid, "订阅执行策略无效", nil)
	}
	if _, err := cronFromIntervalMinutes(input.Schedule.Minutes); err != nil {
		return input, nil, appError(CodeFollowConfigurationInvalid, "订阅间隔无法转换为标准五段 Cron，请选择整分钟、整小时或整天周期", err)
	}
	if len(input.Seasons) == 0 || len(input.Seasons) > 20 || !intsInRange(input.Seasons, 0, 200) {
		return input, nil, appError(CodeFollowConfigurationInvalid, "订阅季选择无效", nil)
	}
	input.Seasons = uniqueSortedInts(input.Seasons, 0, 200, 20)
	if len(input.SiteIDs) == 0 || len(input.SiteIDs) > 20 || !positiveUints(input.SiteIDs) {
		return input, nil, appError(CodeFollowConfigurationInvalid, "订阅站点选择无效", nil)
	}
	input.SiteIDs = uniqueSortedUintsByOrder(input.SiteIDs, 20)
	var library models.MediaLibrary
	if err := s.db.Where("id = ? AND enabled = ?", input.MediaLibraryID, true).First(&library).Error; err != nil {
		return input, nil, appError(CodeFollowConfigurationInvalid, "订阅目标媒体库不存在或已停用", err)
	}
	if !actor.CanResource(authz.PermissionDownloadsCreate, models.AuthorizationResourceMediaLibrary, uintID(library.ID)) || !actor.CanResource(authz.PermissionMediaLibrariesRead, models.AuthorizationResourceMediaLibrary, uintID(library.ID)) {
		return input, nil, appError(CodePermissionDenied, "无权让订阅入库到这个媒体库", nil)
	}
	var sites []models.Site
	if err := s.db.Where("id IN ? AND enabled = ?", input.SiteIDs, true).Find(&sites).Error; err != nil || (requireRoutes && len(sites) != len(input.SiteIDs)) {
		return input, nil, appError(CodeFollowConfigurationInvalid, "订阅站点不存在或已停用", err)
	}
	allowedSites := make(map[uint]struct{}, len(sites))
	for _, site := range sites {
		if !actor.CanResource(authz.PermissionDiscoveryRead, models.AuthorizationResourceSite, uintID(site.ID)) {
			if requireRoutes {
				return input, nil, appError(CodePermissionDenied, "无权让订阅搜索所选站点", nil)
			}
			continue
		}
		allowedSites[site.ID] = struct{}{}
	}
	if !requireRoutes {
		// A future run intersects its frozen selection with current authority.
		// Do not rewrite the stored subscription, or block its other sites.
		filtered := make([]uint, 0, len(input.SiteIDs))
		for _, id := range input.SiteIDs {
			if _, allowed := allowedSites[id]; allowed {
				filtered = append(filtered, id)
			}
		}
		input.SiteIDs = filtered
		if len(filtered) == 0 {
			return input, nil, appError(CodePermissionDenied, "订阅没有当前允许搜索的站点，请联系管理员调整权限", nil)
		}
	}
	if requireRoutes {
		for _, site := range sites {
			if s.downloads != nil {
				libraryID := library.ID
				recommendation, routeErr := s.downloads.RecommendSourceRoute(context.Background(), actor, site.ID, &libraryID)
				if routeErr != nil {
					return input, nil, routeErr
				}
				if recommendation.Recommended == nil {
					return input, nil, appError(CodeFollowConfigurationInvalid, "所选站点没有可用的下载器与目标媒体库路线", nil)
				}
			} else {
				var downloaders []models.Downloader
				if err := s.db.Where("enabled = ?", true).Order("sort_order,id").Find(&downloaders).Error; err != nil {
					return input, nil, err
				}
				matched := false
				for _, downloader := range downloaders {
					if !actor.CanResource(authz.PermissionDownloadsCreate, models.AuthorizationResourceDownloader, downloader.ID) {
						continue
					}
					if routeKind, routeErr := routeSourceForSite(site); routeErr == nil && routeDownloaderApplicable(routeKind, downloader) && s.validateFollowRoute(context.Background(), downloader, library, []models.Site{site}) == nil {
						matched = true
						break
					}
				}
				if !matched {
					return input, nil, appError(CodeFollowConfigurationInvalid, "所选站点没有可用的下载器与目标媒体库路线", nil)
				}
			}
		}
	}
	var err error
	if err = validateAcquisitionPreference(input.Filters.AcquisitionPreference, true); err != nil {
		return input, nil, err
	}
	input.Filters.Subtitles, err = normalizeSubtitlePolicy(input.Filters.Subtitles)
	if err != nil {
		return input, nil, err
	}
	for _, values := range []*[]string{&input.Filters.Resolutions, &input.Filters.VideoCodecs, &input.Filters.Qualities, &input.Filters.IncludeKeywords, &input.Filters.ExcludeKeywords, &input.Filters.ReleaseGroups, &input.Filters.ExcludeReleaseGroups} {
		*values, err = normalizeRuleStrings(*values)
		if err != nil {
			return input, nil, err
		}
	}
	if input.Filters.MinSeeders < 0 || input.Filters.MinSeeders > 100000 || !validOptionalInt(input.Filters.MaxAgeHours, 1, 87600) || !validOptionalInt64(input.Filters.MinSizeBytes, 0, 1<<50) || !validOptionalInt64(input.Filters.MaxSizeBytes, 1, 1<<50) || (input.Filters.MinSizeBytes != nil && input.Filters.MaxSizeBytes != nil && *input.Filters.MinSizeBytes > *input.Filters.MaxSizeBytes) {
		return input, nil, appError(CodeFollowConfigurationInvalid, "订阅过滤规则无效", nil)
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return input, nil, err
	}
	if len(raw) > 32*1024 {
		return input, nil, appError(CodeFollowConfigurationInvalid, "订阅执行策略过大", nil)
	}
	if err := validatePrivateState(raw); err != nil {
		return input, nil, appError(CodeFollowConfigurationInvalid, "订阅执行策略包含不安全内容", nil)
	}
	_ = tmdbID
	return input, raw, nil
}

// validateFollowRoute is the isolated-test fallback when DownloadService is
// not wired. Production defaults, saves, and execution use RecommendSourceRoute
// and SiteService.Download for the authoritative source and target checks.
func (s *FollowService) validateFollowRoute(ctx context.Context, downloader models.Downloader, library models.MediaLibrary, sites []models.Site) error {
	if !downloader.Enabled {
		return appError(CodeFollowConfigurationInvalid, "订阅下载器不存在或已停用", nil)
	}
	if !library.Enabled {
		return appError(CodeFollowConfigurationInvalid, "订阅目标媒体库不存在或已停用", nil)
	}
	sourceKind := downloadpkg.SourceURL
	for _, record := range sites {
		source, err := routeSourceForSite(record)
		if source == RouteSource115Share {
			if downloader.Type != models.DownloaderTypePan115Offline {
				return appError(CodeFollowConfigurationInvalid, "网盘站点需要支持分享转存的 115 下载器", nil)
			}
			sourceKind = downloadpkg.SourcePan115Share
		}
		if downloader.Type == models.DownloaderTypePan115Offline && (err != nil || source != RouteSourceBT && source != RouteSource115Share) {
			return appError(CodeFollowConfigurationInvalid, "订阅包含 PT 或未知来源站点，不能使用 115 离线下载", nil)
		}
	}
	if s.downloads != nil {
		target, _, err := s.downloads.snapshotDownloadTarget(ctx, downloader, library, sourceKind)
		if err != nil {
			return err
		}
		if _, err := s.downloads.settings.SnapshotForRoute(ctx, downloader.Type, target.RouteKind); err != nil {
			return err
		}
		return nil
	}
	// Unit-level fallback for isolated FollowService tests. Production wiring
	// always sets DownloadService above, which is the capability/identity
	// authority shared with route preview and actual submission.
	var storage models.Storage
	if err := s.db.First(&storage, library.StorageID).Error; err != nil || !storage.Enabled {
		return appError(CodeFollowConfigurationInvalid, "订阅目标媒体库 Storage 不可用", err)
	}
	if storage.Type == models.StorageTypeLocal {
		if _, err := medialibrary.ResolveRoot(storage.RootPath, library.RelativeRoot); err != nil {
			return appError(CodeFollowConfigurationInvalid, "订阅目标媒体库目录不可用", err)
		}
	} else if storage.Type != models.StorageTypePan115 || storage.ConnectionID == nil || strings.TrimSpace(library.ProviderRootID) == "" || library.TransferMode != models.MediaLibraryTransferMove && library.TransferMode != models.MediaLibraryTransferCopy {
		return appError(CodeFollowConfigurationInvalid, "订阅目标媒体库不可写", nil)
	}
	var profile models.MediaClassificationProfile
	if err := s.db.First(&profile, library.ProfileID).Error; err != nil {
		return appError(CodeFollowConfigurationInvalid, "订阅目标媒体库分类规则不可用", err)
	}
	return nil
}

func validateFollowSeasons(coverage MediaCoverage, seasons []int) error {
	if coverage.TV == nil {
		return appError(CodeFollowConfigurationInvalid, "订阅季信息不可用", nil)
	}
	available := make(map[int]struct{}, len(coverage.TV.Seasons))
	for _, season := range coverage.TV.Seasons {
		available[season.SeasonNumber] = struct{}{}
	}
	for _, season := range seasons {
		if _, ok := available[season]; !ok {
			return appError(CodeFollowConfigurationInvalid, "订阅包含不存在的季", nil)
		}
	}
	return nil
}

func (s *FollowService) getSummary(id string) (FollowSummary, error) {
	var record models.FollowSubscription
	if err := s.db.First(&record, "id = ?", id).Error; err != nil {
		if err == gorm.ErrRecordNotFound {
			return FollowSummary{}, appError(CodeFollowNotFound, "订阅不存在", err)
		}
		return FollowSummary{}, err
	}
	item, err := followSummary(record)
	if err != nil {
		return FollowSummary{}, err
	}
	items := []FollowSummary{item}
	if err = s.projectOwnerNames(items); err != nil {
		return FollowSummary{}, err
	}
	return items[0], nil
}

// Resolve only owners of summaries already authorized by the caller. A page
// uses one query and never loads credentials or requires user-directory access.
func (s *FollowService) projectOwnerNames(items []FollowSummary) error {
	if len(items) == 0 {
		return nil
	}
	ids := make([]uint, 0, len(items))
	seen := make(map[uint]struct{}, len(items))
	for _, item := range items {
		if _, exists := seen[item.OwnerID]; !exists {
			ids = append(ids, item.OwnerID)
			seen[item.OwnerID] = struct{}{}
		}
	}
	var owners []struct {
		ID          uint
		Username    string
		DisplayName string
	}
	if err := s.db.Model(&models.User{}).Select("id", "username", "display_name").Where("id IN ?", ids).Find(&owners).Error; err != nil {
		return err
	}
	names := make(map[uint]string, len(owners))
	for _, owner := range owners {
		name, username := strings.TrimSpace(owner.DisplayName), strings.TrimSpace(owner.Username)
		if name == "" {
			name = username
		} else if username != "" && name != username {
			name += "（" + username + "）"
		}
		names[owner.ID] = name
	}
	for i := range items {
		name, exists := names[items[i].OwnerID]
		items[i].OwnerName = name
		if !exists {
			items[i].OwnerName = "已删除账号"
		}
	}
	return nil
}

type followCatalogMetadata struct {
	poster   string
	finished bool
}

func followPosterRef(current, observed string) string {
	if current != "" {
		return current
	}
	if len(observed) <= 1024 && strings.HasPrefix(observed, "/api/v1/discovery/images/") {
		return observed
	}
	return ""
}

// Fill old missing artwork from the same authorized effective Catalog used by
// browsing. Reads stay local and bounded; a failure keeps the subscription
// visible for its existing scheduled reconciliation.
func (s *FollowService) catalogMetadata(actor Actor, records []models.FollowSubscription) map[string]followCatalogMetadata {
	result := make(map[string]followCatalogMetadata)
	if s.coverage == nil || len(records) == 0 {
		return result
	}
	libraries, identities := []uint{}, []int64{}
	snapshots := make(map[string]FollowExecutionSnapshot, len(records))
	for _, record := range records {
		var snapshot FollowExecutionSnapshot
		if json.Unmarshal([]byte(record.ExecutionSnapshotJSON), &snapshot) != nil || snapshot.MediaLibraryID == 0 || !taskLibraryVisible(actor, snapshot.MediaLibraryID) {
			continue
		}
		snapshots[record.ID] = snapshot
		libraries = append(libraries, snapshot.MediaLibraryID)
		identities = append(identities, record.TMDBID)
	}
	if len(libraries) == 0 {
		return result
	}
	facade := &MediaLibraryService{db: s.db, catalogStore: s.coverage.catalogStore, metadata: s.coverage.metadata}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = facade.withCatalogReadTx(ctx, func(tx *gorm.DB) error {
		var enabled []uint
		if err := tx.Model(&models.MediaLibrary{}).Select("media_libraries.id").
			Joins("JOIN storages ON storages.id = media_libraries.storage_id").
			Where("media_libraries.id IN ? AND media_libraries.enabled = ? AND storages.enabled = ?", libraries, true, true).
			Pluck("media_libraries.id", &enabled).Error; err != nil {
			return err
		}
		libraries = enabled
		if len(libraries) == 0 {
			return nil
		}
		reader, err := PinCatalogTx(tx, libraries)
		if err != nil {
			return err
		}
		var details []struct {
			LibraryID    uint
			TMDBID       int64
			MetadataJSON string
		}
		ranked := reader.Recognitions().Select("media_library_recognitions.library_id, media_library_recognitions.tmdb_id, media_library_recognitions.metadata_json, ROW_NUMBER() OVER (PARTITION BY media_library_recognitions.library_id, media_library_recognitions.tmdb_id ORDER BY media_library_recognitions.updated_at DESC, media_library_recognitions.id DESC) AS metadata_rank").
			Where("media_library_recognitions.media_type = ? AND media_library_recognitions.library_id IN ? AND media_library_recognitions.tmdb_id IN ?", "tv", libraries, identities).
			Where("EXISTS (?)", reader.VisibleEntries().Select("1").Where("media_library_entries.library_id = media_library_recognitions.library_id AND media_library_entries.recognition_id = media_library_recognitions.id AND media_library_entries.match_status = ?", mediaRecognitionStatusMatched))
		if err := tx.Table("(?) AS ranked_metadata", ranked).Where("metadata_rank = 1").Limit(1000).Scan(&details).Error; err != nil {
			return err
		}
		var coordinates []struct {
			LibraryID  uint
			TMDBID     int64
			Season     int
			Present    int
			MinEpisode int
			MaxEpisode int
		}
		if err := reader.VisibleEntries().Select("library_id, tmdb_id, season, COUNT(DISTINCT episode) AS present, MIN(episode) AS min_episode, MAX(episode) AS max_episode").
			Where("media_type = ? AND library_id IN ? AND tmdb_id IN ? AND season IS NOT NULL AND episode > 0 AND match_status = ?", "tv", libraries, identities, mediaRecognitionStatusMatched).
			Group("library_id,tmdb_id,season").Limit(20001).Scan(&coordinates).Error; err != nil {
			return err
		}
		counts := make(map[[3]int64][3]int, len(coordinates))
		if len(coordinates) <= 20000 {
			for _, row := range coordinates {
				counts[[3]int64{int64(row.LibraryID), row.TMDBID, int64(row.Season)}] = [3]int{row.Present, row.MinEpisode, row.MaxEpisode}
			}
		}
		byWork := make(map[[2]int64]tmdb.Snapshot, len(details))
		for _, row := range details {
			_, snapshot, err := decodeRecognitionMetadata(row.MetadataJSON)
			if err == nil && snapshot.MediaType == "tv" && snapshot.TMDBID == row.TMDBID {
				byWork[[2]int64{int64(row.LibraryID), row.TMDBID}] = snapshot
			}
		}
		imageClient := facade.catalogImageClientTx(tx)
		for _, record := range records {
			selected, allowed := snapshots[record.ID]
			if !allowed {
				continue
			}
			snapshot, found := byWork[[2]int64{int64(selected.MediaLibraryID), record.TMDBID}]
			if !found {
				continue
			}
			metadata := followCatalogMetadata{poster: catalogImageURLWithClient(imageClient, snapshot.PosterPath, "w500")}
			metadata.finished = len(selected.Seasons) > 0 && (strings.EqualFold(snapshot.Status, "Ended") || strings.EqualFold(snapshot.Status, "Canceled"))
			for _, number := range selected.Seasons {
				declared := 0
				for _, season := range snapshot.Seasons {
					if season.SeasonNumber == number {
						declared = season.EpisodeCount
						break
					}
				}
				observed := counts[[3]int64{int64(selected.MediaLibraryID), record.TMDBID, int64(number)}]
				metadata.finished = metadata.finished && declared > 0 && observed == [3]int{declared, 1, declared}
			}
			result[record.ID] = metadata
		}
		return nil
	})
	return result
}

func projectFollowCatalogMetadata(records []models.FollowSubscription, items []FollowSummary, metadata map[string]followCatalogMetadata) {
	for index, record := range records {
		if record.Status == models.FollowStatusCompleted && record.NextRunAt != nil {
			items[index].Status = models.FollowStatusActive
			if metadata[record.ID].finished {
				items[index].Status = models.FollowStatusCompleted
				items[index].NextRunAt = nil
			}
		}
		if items[index].Snapshot.MediaLibraryID != 0 {
			items[index].PosterRef = followPosterRef(items[index].PosterRef, metadata[record.ID].poster)
		}
	}
}

func followSummary(record models.FollowSubscription) (FollowSummary, error) {
	var snapshot FollowExecutionSnapshot
	if err := json.Unmarshal([]byte(record.ExecutionSnapshotJSON), &snapshot); err != nil {
		return FollowSummary{}, err
	}
	snapshot = normalizeFollowExecutionSnapshot(snapshot)
	return FollowSummary{CaughtUp: record.ProgressTarget > 0 && record.ProgressPresent >= record.ProgressTarget && record.ProgressMissing == 0, ID: record.ID, OwnerID: record.OwnerID, MediaType: record.MediaType, TMDBID: record.TMDBID, Title: record.Title, Year: record.Year, PosterRef: record.PosterRef, Status: record.Status, Revision: record.Revision, Snapshot: snapshot, ProgressTarget: record.ProgressTarget, ProgressPresent: record.ProgressPresent, ProgressMissing: record.ProgressMissing, LastRunID: record.LastRunID, LastRunAt: record.LastRunAt, NextRunAt: record.NextRunAt, LastErrorCode: record.LastErrorCode, LastErrorMessage: record.LastErrorMessage, CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt}, nil
}

func normalizeFollowExecutionSnapshot(input FollowExecutionSnapshot) FollowExecutionSnapshot {
	input.Version = 2
	input.RoutingPolicy = "source_priority"
	input.DownloaderID = ""
	return input
}

func requireSourceAwareFollowWrite(input FollowExecutionSnapshot) error {
	if input.Version != 2 || input.RoutingPolicy != "source_priority" || strings.TrimSpace(input.DownloaderID) != "" {
		return appError(CodePlayerUpdateRequired, "订阅下载器已改为按站点来源自动选择，请升级 Player 后重新保存", nil)
	}
	return nil
}
func followConstraintError(err error) error {
	if err != nil && (strings.Contains(strings.ToLower(err.Error()), "unique") || strings.Contains(strings.ToLower(err.Error()), "constraint")) {
		return appError(CodeFollowConflict, "所选剧集季已被订阅", err)
	}
	return err
}
func uniqueSortedInts(values []int, min, max, limit int) []int {
	seen := map[int]struct{}{}
	result := []int{}
	for _, v := range values {
		if v < min || v > max {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		result = append(result, v)
	}
	sort.Ints(result)
	if len(result) > limit {
		return result[:limit]
	}
	return result
}
func intsInRange(values []int, min, max int) bool {
	for _, value := range values {
		if value < min || value > max {
			return false
		}
	}
	return true
}
func positiveUints(values []uint) bool {
	for _, value := range values {
		if value == 0 {
			return false
		}
	}
	return true
}
func uniqueSortedUintsByOrder(values []uint, limit int) []uint {
	seen := map[uint]struct{}{}
	result := []uint{}
	for _, v := range values {
		if v == 0 {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		result = append(result, v)
		if len(result) == limit {
			break
		}
	}
	return result
}
func normalizeRuleStrings(values []string) ([]string, error) {
	if len(values) > 16 {
		return nil, appError(CodeFollowConfigurationInvalid, "订阅规则数量过多", nil)
	}
	seen := map[string]struct{}{}
	result := []string{}
	for _, value := range values {
		value = strings.Join(strings.Fields(value), " ")
		if value == "" {
			continue
		}
		if len([]rune(value)) > 64 || strings.ContainsAny(value, "\x00\r\n") {
			return nil, appError(CodeFollowConfigurationInvalid, "订阅规则文本无效", nil)
		}
		lower := strings.ToLower(value)
		if strings.HasPrefix(lower, "magnet:") || strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") || strings.Contains(lower, "cookie=") || strings.Contains(lower, "passkey=") || strings.Contains(lower, "password=") || strings.Contains(lower, "authorization:") || strings.Contains(lower, "api_key=") {
			return nil, appError(CodeFollowConfigurationInvalid, "订阅规则不能包含地址或凭据", nil)
		}
		key := strings.ToLower(value)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, value)
	}
	return result, nil
}
func validOptionalInt(value *int, min, max int) bool {
	return value == nil || *value >= min && *value <= max
}
func validOptionalInt64(value *int64, min, max int64) bool {
	return value == nil || *value >= min && *value <= max
}

// LockCurrentSubscription is used by the worker immediately before each
// download handoff. It deliberately ignores revision changes (the run snapshot
// is immutable) while pause/delete remains an immediate stop signal.
func (s *FollowService) LockCurrentSubscription(tx *gorm.DB, id string) (models.FollowSubscription, error) {
	var record models.FollowSubscription
	err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&record, "id = ?", id).Error
	return record, err
}
