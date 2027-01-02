package services

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/authz"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/medialibrary"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	storagefs "github.com/yuanjing-hash/OhMyCine-Server/internal/storage"
	cloudpkg "github.com/yuanjing-hash/OhMyCine-Server/pkg/cloud"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const mediaCatalogDeletionPreviewTTL = 5 * time.Minute

type MediaCatalogDeletionPreviewResult struct {
	DeletionID        string    `json:"deletion_id"`
	LibraryID         uint      `json:"library_id"`
	LibraryName       string    `json:"library_name"`
	StorageType       string    `json:"storage_type"`
	Title             string    `json:"title"`
	FileCount         int       `json:"file_count"`
	TotalBytes        int64     `json:"total_bytes"`
	RelativePaths     []string  `json:"relative_paths"`
	STRMImpactCount   int64     `json:"strm_impact_count"`
	MissingCount      int       `json:"missing_count"`
	Warnings          []string  `json:"warnings"`
	ConfirmationToken string    `json:"confirmation_token"`
	ExpiresAt         time.Time `json:"expires_at"`
}

type MediaCatalogDeletionResult struct {
	Deleted      bool `json:"deleted"`
	RemovedFiles int  `json:"removed_files"`
	MissingFiles int  `json:"missing_files"`
}

type mediaCatalogDeletionSnapshot struct {
	Title          string                     `json:"title,omitempty"`
	Version        int                        `json:"version"`
	CatalogFence   *catalogDeletionFence      `json:"catalog_fence,omitempty"`
	BoundaryDigest string                     `json:"boundary_digest"`
	AssetDigest    string                     `json:"asset_digest,omitempty"`
	LibraryRootID  string                     `json:"library_root_id,omitempty"`
	Items          []mediaCatalogDeletionItem `json:"items"`
}

type mediaCatalogDeletionItem struct {
	EntryID          uint      `json:"entry_id"`
	SourceAssetID    uint      `json:"source_asset_id,omitempty"`
	RelativePath     string    `json:"relative_path"`
	ProviderItemID   string    `json:"provider_item_id,omitempty"`
	ProviderParentID string    `json:"provider_parent_id,omitempty"`
	ProviderName     string    `json:"provider_name,omitempty"`
	ProviderSHA1     string    `json:"provider_sha1,omitempty"`
	Size             int64     `json:"size"`
	ModifiedAt       time.Time `json:"modified_at"`
}

type mediaCatalogDeletionState struct {
	Version         int           `json:"version"`
	Completed       map[uint]bool `json:"completed"`
	CompletedAssets map[uint]bool `json:"completed_assets,omitempty"`
	Removed         int           `json:"removed"`
	Missing         int           `json:"missing"`
}

func (s *MediaLibraryService) PreviewCatalogDeletion(ctx context.Context, actor Actor, libraryID uint, workToken string, request RequestContext) (MediaCatalogDeletionPreviewResult, error) {
	ctx, cancel := boundedTransferDeletionContext(ctx)
	defer cancel()
	return s.previewCatalogDeletion(ctx, actor, libraryID, workToken, request, nil)
}

func (s *MediaLibraryService) PreviewCatalogDeletionProgress(ctx context.Context, actor Actor, libraryID uint, workToken string, request RequestContext, progress func(MediaCatalogDeletionProgress)) (MediaCatalogDeletionPreviewResult, error) {
	return s.previewCatalogDeletion(ctx, actor, libraryID, workToken, request, progress)
}

func (s *MediaLibraryService) previewCatalogDeletion(ctx context.Context, actor Actor, libraryID uint, workToken string, request RequestContext, progress func(MediaCatalogDeletionProgress)) (MediaCatalogDeletionPreviewResult, error) {
	ctx = cloudpkg.WithReadClass(ctx, cloudpkg.ReadClassInteractive)
	if !actor.CanResource(authz.PermissionMediaLibrariesMediaDelete, models.AuthorizationResourceMediaLibrary, uintID(libraryID)) {
		return MediaCatalogDeletionPreviewResult{}, appError(CodePermissionDenied, "无权删除媒体库作品源文件", nil)
	}
	workKey, err := decodeCatalogToken(workToken)
	if err != nil {
		return MediaCatalogDeletionPreviewResult{}, err
	}
	write, err := s.captureCatalogDeletion(ctx, libraryID, workKey, nil)
	if err != nil {
		return MediaCatalogDeletionPreviewResult{}, err
	}
	library, storage, entries := write.Library, write.Storage, write.Entries
	if len(entries) == 0 {
		return MediaCatalogDeletionPreviewResult{}, appError(CodeNotFound, "媒体作品不存在", nil)
	}
	planned := deletionItemsFromWrite(write)
	snapshot := mediaCatalogDeletionSnapshot{Version: 4, Title: catalogDeletionTitle(entries), CatalogFence: &write.Fence, BoundaryDigest: catalogDeletionBoundaryDigest(library, storage), AssetDigest: catalogDeletionAssetDigest(write.Assets), Items: make([]mediaCatalogDeletionItem, 0, len(planned))}
	missing := 0
	missingPaths := map[string]bool{}
	report := func() {
		if progress != nil {
			progress(MediaCatalogDeletionProgress{Phase: "preparing", Title: snapshot.Title, ProcessedFiles: len(snapshot.Items), TotalFiles: len(planned), MissingFiles: missing})
		}
	}
	appendItem := func(item mediaCatalogDeletionItem) { snapshot.Items = append(snapshot.Items, item); report() }
	report()
	switch storage.Type {
	case models.StorageTypeLocal:
		root, rootErr := catalogLocalDeletionRoot(storage, library)
		if rootErr != nil {
			return MediaCatalogDeletionPreviewResult{}, rootErr
		}
		for _, item := range planned {
			target, resolveErr := catalogLocalDeletionTarget(root, item.RelativePath)
			if resolveErr != nil {
				return MediaCatalogDeletionPreviewResult{}, appError(CodeMediaCatalogDeletionChanged, "媒体文件路径越界", nil)
			}
			info, statErr := os.Lstat(target)
			if errors.Is(statErr, os.ErrNotExist) {
				missing++
				missingPaths[item.RelativePath] = true
				appendItem(item)
				continue
			}
			if statErr != nil {
				return MediaCatalogDeletionPreviewResult{}, appError(CodeMediaCatalogDeletionUnavailable, "暂时无法读取媒体文件，请重试", statErr)
			}
			if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() != item.Size || (write.Head.Mode == "versioned" && !item.ModifiedAt.IsZero() && !info.ModTime().Equal(item.ModifiedAt)) || ensureSafeDirectoryPath(root, filepath.Dir(target), false) != nil {
				return MediaCatalogDeletionPreviewResult{}, appError(CodeMediaCatalogDeletionChanged, "待删除文件与当前目录记录不一致，请重新读取删除清单", nil)
			}
			appendItem(item)
		}
	case models.StorageTypePan115:
		if storage.ConnectionID == nil || s.connections == nil {
			return MediaCatalogDeletionPreviewResult{}, appError(CodeMediaCatalogDeletionUnavailable, "115 连接不可用", nil)
		}
		_, driver, driverErr := s.connections.driver(*storage.ConnectionID)
		if driverErr != nil {
			return MediaCatalogDeletionPreviewResult{}, appError(CodeMediaCatalogDeletionUnavailable, "115 连接不可用", driverErr)
		}
		reads := newCatalogDeletionReads(driver)
		root, rootErr := providerItemWithinRoot(ctx, reads, library.ProviderRootID, storage.RootPath)
		if ErrorCode(rootErr) == CodeMediaCatalogDeletionUnavailable {
			return MediaCatalogDeletionPreviewResult{}, rootErr
		}
		if rootErr != nil || !root.IsDir {
			return MediaCatalogDeletionPreviewResult{}, appError(CodeMediaCatalogDeletionChanged, "115 媒体库边界已变化", rootErr)
		}
		snapshot.LibraryRootID = root.ID
		for _, item := range planned {
			current, statErr := providerItemWithinRoot(ctx, reads, item.ProviderItemID, root.ID)
			if code, _ := cloudpkg.ErrorInfo(statErr); code == cloudpkg.CodeNotFound {
				missing++
				missingPaths[item.RelativePath] = true
				appendItem(item)
				continue
			}
			if ErrorCode(statErr) == CodeMediaCatalogDeletionUnavailable {
				return MediaCatalogDeletionPreviewResult{}, statErr
			}
			if statErr != nil || current.IsDir || current.Size != item.Size {
				return MediaCatalogDeletionPreviewResult{}, appError(CodeMediaCatalogDeletionChanged, "115 待删除文件与当前目录记录不一致，请重新读取删除清单", statErr)
			}
			item.ProviderParentID, item.ProviderName, item.ProviderSHA1 = current.ParentID, current.Name, strings.TrimSpace(current.SHA1)
			appendItem(item)
		}
	default:
		return MediaCatalogDeletionPreviewResult{}, appError(CodeMediaCatalogDeletionUnavailable, "当前媒体库存储不支持安全删除", nil)
	}
	token, tokenHash, err := newOpaqueConfirmationToken()
	if err != nil {
		return MediaCatalogDeletionPreviewResult{}, err
	}
	now := time.Now().UTC()
	snapshotRaw, _ := json.Marshal(snapshot)
	stateRaw, _ := json.Marshal(mediaCatalogDeletionState{Version: 1, Completed: map[uint]bool{}})
	preview := models.MediaCatalogDeletionPreview{ID: uuid.NewString(), TokenHash: tokenHash, ActorID: actor.User.ID, LibraryID: library.ID, WorkKey: workKey, EntryDigest: catalogDeletionDigest(entries), StorageType: storage.Type, SnapshotJSON: string(snapshotRaw), StateJSON: string(stateRaw), ExpiresAt: now.Add(mediaCatalogDeletionPreviewTTL), CreatedAt: now, UpdatedAt: now}
	if err := s.db.Transaction(func(tx *gorm.DB) error {
		reader, err := PinCatalogTx(tx, []uint{libraryID})
		if err != nil {
			return err
		}
		if err := validateCatalogDeletionTx(tx, reader, write, true); err != nil {
			return err
		}
		if err := saveCatalogDeletionPreviewTx(tx, &preview, snapshot); err != nil {
			return err
		}
		// A resumed physical owner retains its original confirmation scope.
		if err := json.Unmarshal([]byte(preview.SnapshotJSON), &snapshot); err != nil {
			return err
		}
		return s.audit.Record(tx, &actor.User.ID, "media_catalog.deletion_preview", "media_library", fmt.Sprint(library.ID), "success", map[string]any{"work_hash": catalogWorkHash(workKey), "files": len(snapshot.Items), "storage_type": storage.Type}, request)
	}); err != nil {
		return MediaCatalogDeletionPreviewResult{}, err
	}
	paths := make([]string, 0, min(len(snapshot.Items), 20))
	missing = 0
	var total int64
	for _, item := range snapshot.Items {
		if missingPaths[item.RelativePath] {
			missing++
		}
		if len(paths) < 20 {
			paths = append(paths, strings.TrimPrefix(item.RelativePath, "/"))
		}
		total += max(item.Size, 0)
	}
	warnings := []string{"只会删除本次预览列出的当前媒体库文件；不会跨媒体库删除同名作品。"}
	if storage.Type == models.StorageTypePan115 {
		warnings = append(warnings, "115 文件会进入回收站，本操作不会自动清空回收站。")
	}
	return MediaCatalogDeletionPreviewResult{DeletionID: preview.ID, LibraryID: library.ID, LibraryName: library.Name, StorageType: storage.Type, Title: catalogDeletionTitle(entries), FileCount: len(snapshot.Items), TotalBytes: total, RelativePaths: paths, STRMImpactCount: s.catalogSTRMImpact(library.ID, entries), MissingCount: missing, Warnings: warnings, ConfirmationToken: token, ExpiresAt: preview.ExpiresAt}, nil
}

func (s *MediaLibraryService) ConfirmCatalogDeletion(ctx context.Context, actor Actor, libraryID uint, workToken, token string, request RequestContext) (MediaCatalogDeletionResult, error) {
	ctx, cancel := boundedTransferDeletionContext(ctx)
	defer cancel()
	return s.confirmCatalogDeletion(ctx, actor, libraryID, workToken, token, request, nil)
}

func (s *MediaLibraryService) ConfirmCatalogDeletionProgress(ctx context.Context, actor Actor, libraryID uint, workToken, token string, request RequestContext, progress func(MediaCatalogDeletionProgress)) (MediaCatalogDeletionResult, error) {
	return s.confirmCatalogDeletion(ctx, actor, libraryID, workToken, token, request, progress)
}

func (s *MediaLibraryService) confirmCatalogDeletion(ctx context.Context, actor Actor, libraryID uint, workToken, token string, request RequestContext, progress func(MediaCatalogDeletionProgress)) (MediaCatalogDeletionResult, error) {
	ctx = cloudpkg.WithReadClass(ctx, cloudpkg.ReadClassInteractive)
	if !actor.CanResource(authz.PermissionMediaLibrariesMediaDelete, models.AuthorizationResourceMediaLibrary, uintID(libraryID)) {
		return MediaCatalogDeletionResult{}, appError(CodePermissionDenied, "无权删除媒体库作品源文件", nil)
	}
	workKey, err := decodeCatalogToken(workToken)
	if err != nil {
		return MediaCatalogDeletionResult{}, err
	}
	token = strings.TrimSpace(token)
	if len(token) != 43 {
		return MediaCatalogDeletionResult{}, appError(CodeMediaCatalogDeletionExpired, "删除确认已失效，请重新预览", nil)
	}
	hash := sha256.Sum256([]byte(token))
	tokenHash := hex.EncodeToString(hash[:])
	var preview models.MediaCatalogDeletionPreview
	if err := s.db.First(&preview, "token_hash = ?", tokenHash).Error; err != nil {
		return MediaCatalogDeletionResult{}, appError(CodeMediaCatalogDeletionExpired, "删除确认已失效，请重新预览", nil)
	}
	now := time.Now().UTC()
	if preview.ActorID != actor.User.ID || preview.LibraryID != libraryID || preview.WorkKey != workKey || preview.ConsumedAt != nil || !preview.ExpiresAt.After(now) {
		return MediaCatalogDeletionResult{}, appError(CodeMediaCatalogDeletionExpired, "删除确认已失效，请重新预览", nil)
	}
	var snapshot mediaCatalogDeletionSnapshot
	var state mediaCatalogDeletionState
	if json.Unmarshal([]byte(preview.SnapshotJSON), &snapshot) != nil || (snapshot.Version != 2 && snapshot.Version != 3 && snapshot.Version != 4) || json.Unmarshal([]byte(preview.StateJSON), &state) != nil || state.Version != 1 {
		return MediaCatalogDeletionResult{}, appError(CodeMediaCatalogDeletionChanged, "删除预览损坏，请重新预览", nil)
	}
	if state.Completed == nil {
		state.Completed = map[uint]bool{}
	}
	if state.CompletedAssets == nil {
		state.CompletedAssets = map[uint]bool{}
	}
	report := func(phase string) {
		if progress != nil {
			progress(MediaCatalogDeletionProgress{DeletionID: preview.ID, Phase: phase, Title: snapshot.Title, ProcessedFiles: state.completedCount(), TotalFiles: len(snapshot.Items), RemovedFiles: state.Removed, MissingFiles: state.Missing})
		}
	}
	report("deleting")
	write, err := s.captureCatalogDeletion(ctx, libraryID, workKey, nil)
	if err != nil {
		return MediaCatalogDeletionResult{}, err
	}
	library, storage, entries := write.Library, write.Storage, write.Entries
	if snapshot.Version < 4 {
		write.Assets = nil
	}
	if (snapshot.CatalogFence == nil && write.Head.Mode == "versioned") || (snapshot.Version >= 3 && snapshot.CatalogFence == nil) || (snapshot.CatalogFence != nil && *snapshot.CatalogFence != write.Fence) {
		return MediaCatalogDeletionResult{}, appError(CodeMediaCatalogDeletionChanged, "媒体目录已变化，请重新预览", nil)
	}
	if storage.Type != preview.StorageType || snapshot.BoundaryDigest != catalogDeletionBoundaryDigest(library, storage) || catalogDeletionDigest(entries) != preview.EntryDigest || (snapshot.Version >= 4 && snapshot.AssetDigest != catalogDeletionAssetDigest(write.Assets)) || !snapshotMatchesDeletion(snapshot.Items, write) {
		return MediaCatalogDeletionResult{}, appError(CodeMediaCatalogDeletionChanged, "媒体作品或文件清单已变化，请重新预览", nil)
	}
	defer s.abandonCatalogDeletion(&write)
	if err := s.prepareCatalogDeletion(ctx, &write); err != nil {
		return MediaCatalogDeletionResult{}, catalogDeletionWriteError(err)
	}
	// Claim this execution with a short transaction. A stale request cannot run
	// beside another confirm; a failed request clears the claim after its last
	// durable checkpoint.
	var physicalPermit CatalogPhysicalWritePermit
	if err := s.db.Transaction(func(tx *gorm.DB) error {
		reader, err := PinCatalogTx(tx, []uint{libraryID})
		if err != nil {
			return err
		}
		if err := validateCatalogDeletionTx(tx, reader, write, true); err != nil {
			return err
		}
		var locked models.MediaCatalogDeletionPreview
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&locked, "id = ?", preview.ID).Error; err != nil {
			return err
		}
		claimNow := time.Now().UTC()
		if locked.ActorID != actor.User.ID || locked.LibraryID != libraryID || locked.WorkKey != workKey || locked.ConsumedAt != nil || !locked.ExpiresAt.After(claimNow) {
			return appError(CodeMediaCatalogDeletionExpired, "删除确认已失效，请重新预览", nil)
		}
		if locked.StartedAt != nil && locked.StartedAt.After(time.Now().UTC().Add(-transferDeletionTimeout)) {
			return appError(CodeConflict, "删除任务正在执行", nil)
		}
		if err := tx.Model(&locked).Updates(map[string]any{"started_at": now, "updated_at": now}).Error; err != nil {
			return err
		}
		physicalPermit, err = EnterCatalogPhysicalWriteTx(tx, CatalogPhysicalWriteInput{LibraryID: libraryID, OwnerKind: CatalogPhysicalDeletion, OwnerID: locked.ID, ActorID: actor.User.ID, ClaimAt: now})
		return err
	}); err != nil {
		return MediaCatalogDeletionResult{}, err
	}
	defer quiesceCatalogPhysicalWrite(s.db, physicalPermit, s.log)
	fail := func(cause error) (MediaCatalogDeletionResult, error) {
		raw, _ := json.Marshal(state)
		_ = s.db.Model(&models.MediaCatalogDeletionPreview{}).Where("id = ?", preview.ID).Updates(map[string]any{"state_json": string(raw), "started_at": nil, "last_error_code": CodeMediaCatalogDeletionPartial, "updated_at": time.Now().UTC()}).Error
		_ = s.audit.Record(s.db, &actor.User.ID, "media_catalog.deletion_confirm", "media_library", fmt.Sprint(libraryID), "failure", map[string]any{"work_hash": catalogWorkHash(workKey), "error_code": CodeMediaCatalogDeletionPartial}, request)
		report("interrupted")
		message := "删除未完成，已保存逐文件进度；可重新读取清单后继续"
		if ErrorCode(cause) == CodeMediaCatalogDeletionUnavailable {
			message = ErrorMessage(cause) + "；已保存逐文件进度"
		}
		return MediaCatalogDeletionResult{}, appError(CodeMediaCatalogDeletionPartial, message, cause)
	}
	if storage.Type == models.StorageTypeLocal {
		root, rootErr := catalogLocalDeletionRoot(storage, library)
		if rootErr != nil {
			return fail(rootErr)
		}
		for _, item := range snapshot.Items {
			if state.completed(item) {
				continue
			}
			if err := s.validateCatalogDeletion(ctx, write, false); err != nil {
				return fail(err)
			}
			target, resolveErr := catalogLocalDeletionTarget(root, item.RelativePath)
			if resolveErr != nil {
				return fail(resolveErr)
			}
			info, statErr := os.Lstat(target)
			if errors.Is(statErr, os.ErrNotExist) {
				state.Missing++
			} else if statErr != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() != item.Size || (write.Head.Mode == "versioned" && !item.ModifiedAt.IsZero() && !info.ModTime().Equal(item.ModifiedAt)) || ensureSafeDirectoryPath(root, filepath.Dir(target), false) != nil {
				return fail(errors.New("local media file changed"))
			} else if removeErr := os.Remove(target); removeErr != nil {
				return fail(removeErr)
			} else {
				state.Removed++
				pruneEmptyStagingDirectories(root, filepath.Dir(target))
			}
			state.complete(item)
			if persistErr := s.persistCatalogDeletionState(preview.ID, state); persistErr != nil {
				return fail(persistErr)
			}
			report("deleting")
		}
	} else {
		if storage.ConnectionID == nil || s.connections == nil {
			return fail(errors.New("pan115 connection unavailable"))
		}
		_, driver, driverErr := s.connections.driver(*storage.ConnectionID)
		if driverErr != nil {
			return fail(driverErr)
		}
		mutations, ok := driver.(cloudpkg.MutationDriver)
		if !ok || !mutations.Capabilities().Recycle {
			return fail(errors.New("pan115 recycle unavailable"))
		}
		// Confirmation rechecks every ancestor as well as the actual file.
		reads := &catalogDeletionReads{Driver: driver}
		root, rootErr := providerItemWithinRoot(ctx, reads, library.ProviderRootID, storage.RootPath)
		if rootErr != nil {
			return fail(rootErr)
		}
		if root.ID != snapshot.LibraryRootID {
			return fail(errors.New("pan115 library root changed"))
		}
		for _, item := range snapshot.Items {
			if state.completed(item) {
				continue
			}
			if err := s.validateCatalogDeletion(ctx, write, false); err != nil {
				return fail(err)
			}
			current, statErr := providerItemWithinRoot(ctx, reads, item.ProviderItemID, root.ID)
			if code, _ := cloudpkg.ErrorInfo(statErr); code == cloudpkg.CodeNotFound {
				state.Missing++
			} else if statErr != nil {
				return fail(statErr)
			} else if current.IsDir || current.Size != item.Size || current.ParentID != item.ProviderParentID || current.Name != item.ProviderName || (item.ProviderSHA1 != "" && !strings.EqualFold(strings.TrimSpace(current.SHA1), item.ProviderSHA1)) {
				return fail(errors.New("pan115 media file changed"))
			} else if recycleErr := recycleCatalogItem(ctx, mutations, current.ID); recycleErr != nil {
				return fail(recycleErr)
			} else {
				state.Removed++
			}
			state.complete(item)
			if persistErr := s.persistCatalogDeletionState(preview.ID, state); persistErr != nil {
				return fail(persistErr)
			}
			report("deleting")
		}
	}
	report("committing")
	requiresArtifacts := mediaLibraryRequiresArtifacts(storage.Type, library, s.artifacts != nil)
	var changeRevision, generation uint64
	var artifactScanID uint
	changeReady := false
	for _, item := range snapshot.Items {
		if !state.completed(item) {
			return fail(ErrCatalogInvalid)
		}
	}
	if err := s.commitCatalogDeletion(ctx, &write, func(tx *gorm.DB) error {
		current := write.Entries
		now := time.Now().UTC()
		deletionRun := models.MediaLibraryScanRun{LibraryID: libraryID, Kind: "deletion", Status: "success", Partial: true, CheckpointJSON: "{}", StartedAt: now, FinishedAt: &now, CatalogPublishedAt: &now}
		providerIDs := make([]string, 0, len(snapshot.Items))
		for _, item := range snapshot.Items {
			if item.ProviderItemID != "" {
				providerIDs = append(providerIDs, item.ProviderItemID)
			}
		}
		if storage.Type == models.StorageTypePan115 {
			if err := freezeCloudCleanupDirectoriesTx(tx, &deletionRun, providerIDs); err != nil {
				return err
			}
		}
		cloudCleanup := mediaLibraryRequiresCloudCleanup(library, deletionRun, s.artifacts != nil)
		requiresArtifacts = requiresArtifacts || cloudCleanup
		var profile models.MediaClassificationProfile
		if requiresArtifacts && write.Head.Mode != "versioned" {
			if err := tx.First(&profile, library.ProfileID).Error; err != nil {
				return err
			}
		}
		var deletedScopes []deletedRecognitionScope
		var deletedManifests []uint
		if requiresArtifacts && write.Head.Mode != "versioned" {
			var err error
			deletedScopes, err = captureDeletedEntryRecognitionScopesTx(tx, libraryID, current)
			if err != nil {
				return err
			}
			identities := make([]string, 0, len(current)+len(write.Assets))
			for _, entry := range current {
				identities = append(identities, fmt.Sprintf("entry:%d", entry.ID))
			}
			for _, asset := range write.Assets {
				identities = append(identities, fmt.Sprintf("asset:%d", asset.ID))
			}
			for _, identity := range identities {
				var manifests []models.MediaArtifact
				if err := tx.Where("library_id = ? AND source_identity = ? AND managed = ?", libraryID, identity, true).Find(&manifests).Error; err != nil {
					return err
				}
				for _, manifest := range manifests {
					if err := validateDeletedArtifactOwnerTx(tx, library, storage, profile, manifest.RunID); err != nil {
						return err
					}
					deletedManifests = append(deletedManifests, manifest.ID)
				}
			}
		}
		ids, paths, recognitionIDs := make([]uint, 0, len(current)), make([]string, 0, len(current)), make([]uint, 0)
		for _, entry := range current {
			ids = append(ids, entry.ID)
			paths = append(paths, entry.RelativePath)
			if entry.RecognitionID != nil {
				recognitionIDs = append(recognitionIDs, *entry.RecognitionID)
			}
		}
		assetIDs := make([]uint, 0, len(write.Assets))
		for _, asset := range write.Assets {
			assetIDs = append(assetIDs, asset.ID)
			paths = append(paths, asset.RelativePath)
		}
		if len(assetIDs) > 0 && write.Head.Mode != "versioned" {
			if err := tx.Model(&models.MediaLibrarySourceAsset{}).Where("library_id=? AND id IN ?", libraryID, assetIDs).Updates(map[string]any{"active": false, "updated_at": now}).Error; err != nil {
				return err
			}
		}
		if len(ids) > 0 {
			if write.Head.Mode != "versioned" {
				if err := tx.Where("library_id = ? AND id IN ?", libraryID, ids).Delete(&models.MediaLibraryEntry{}).Error; err != nil {
					return err
				}
			}
			if err := tx.Model(&models.MediaManagedItem{}).Where("library_id = ? AND relative_path IN ? AND active = ?", libraryID, paths, true).Updates(map[string]any{"active": false, "updated_at": time.Now().UTC()}).Error; err != nil {
				return err
			}
		}
		for _, recognitionID := range recognitionIDs {
			if write.Head.Mode == "versioned" || requiresArtifacts {
				break
			}
			var count int64
			if err := tx.Model(&models.MediaLibraryEntry{}).Where("recognition_id = ?", recognitionID).Count(&count).Error; err != nil {
				return err
			}
			if count == 0 {
				if err := tx.Delete(&models.MediaLibraryRecognition{}, recognitionID).Error; err != nil {
					return err
				}
			}
		}
		next := max(max(library.DirtyGeneration, library.ArtifactGeneration), library.BaselineGeneration) + 1
		generations := map[string]any{"dirty_generation": next, "artifact_generation": next}
		if err := tx.Model(&models.MediaLibrary{}).Where("id = ?", libraryID).Updates(generations).Error; err != nil {
			return err
		}
		var updated models.MediaLibrary
		if err := tx.First(&updated, libraryID).Error; err != nil {
			return err
		}
		generation = updated.ArtifactGeneration
		deletionRun.Generation = generation
		if requiresArtifacts && write.Head.Mode == "versioned" {
			if _, err := s.artifacts.BindCatalogGenerationChangesTx(tx, libraryID, generation, write.ArtifactChanges); err != nil {
				return err
			}
		}
		if requiresArtifacts && (write.Head.Mode != "versioned" || cloudCleanup) {
			fingerprint, err := artifactBatchSourceFingerprint(tx, library)
			if err != nil {
				return err
			}
			checkpoint := batchArtifactCheckpoint{Version: 1, Pending: true, SourceFingerprint: fingerprint}
			if write.Head.Mode != "versioned" {
				shared, err := pruneDeletedEmptyRecognitionsTx(tx, library, storage, profile, deletedScopes)
				if err != nil {
					return err
				}
				checkpoint.DeletedManifestIDs = append(deletedManifests, shared...)
			}
			raw, err := json.Marshal(checkpoint)
			if err != nil {
				return err
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal([]byte(deletionRun.CheckpointJSON), &fields); err != nil {
				return err
			}
			var batchFields map[string]json.RawMessage
			if err := json.Unmarshal(raw, &batchFields); err != nil {
				return err
			}
			for key, value := range batchFields {
				fields[key] = value
			}
			raw, err = json.Marshal(fields)
			if err != nil {
				return err
			}
			deletionRun.CheckpointJSON = string(raw)
			if err := freezeDeletedWorkGuards(&deletionRun, deletedScopes); err != nil {
				return err
			}
			if err := tx.Create(&deletionRun).Error; err != nil {
				return err
			}
			artifactScanID = deletionRun.ID
		}
		if s.changes != nil {
			change, changeErr := s.changes.RecordTx(tx, libraryID, updated.DirtyGeneration, models.MediaLibraryChangeRemoval, !requiresArtifacts)
			if changeErr != nil {
				return changeErr
			}
			changeRevision = change.Revision
			changeReady = change.State == models.MediaLibraryChangeReady
		} else if err := tx.Model(&models.MediaLibrary{}).Where("id = ?", libraryID).Update("content_revision", gorm.Expr("content_revision + 1")).Error; err != nil {
			return err
		}
		finished := time.Now().UTC()
		if err := tx.Model(&models.MediaCatalogDeletionPreview{}).Where("id = ?", preview.ID).Updates(map[string]any{"consumed_at": finished, "started_at": nil, "last_error_code": "", "updated_at": finished}).Error; err != nil {
			return err
		}
		if err := SettleCatalogPhysicalWriteTx(tx, physicalPermit, nil); err != nil {
			return err
		}
		return s.audit.Record(tx, &actor.User.ID, "media_catalog.deletion_confirm", "media_library", fmt.Sprint(libraryID), "success", map[string]any{"work_hash": catalogWorkHash(workKey), "files": len(snapshot.Items), "removed": state.Removed, "missing": state.Missing, "storage_type": storage.Type}, request)
	}); err != nil {
		return fail(err)
	}
	if changeReady && changeRevision > 0 && s.changes != nil {
		s.changes.NotifyCommitted(libraryID, changeRevision)
	}
	if requiresArtifacts && generation > 0 {
		if err := s.artifacts.ScheduleGeneration(libraryID, generation); err != nil {
			s.log.Warn().Uint("library_id", libraryID).Str("error_code", "artifact_schedule_pending").Msg("删除已保存，媒体产物任务等待恢复调度")
		} else if artifactScanID > 0 {
			if err := s.acknowledgeBatchArtifactFollowup(ctx, artifactScanID); err != nil {
				return MediaCatalogDeletionResult{}, err
			}
		}
	}
	s.wakeCatalogDeletionReconcile(libraryID)
	report("completed")
	return MediaCatalogDeletionResult{Deleted: true, RemovedFiles: state.Removed, MissingFiles: state.Missing}, nil
}

func deletionItemFromEntry(entry models.MediaLibraryEntry) mediaCatalogDeletionItem {
	return mediaCatalogDeletionItem{EntryID: entry.ID, RelativePath: filepath.ToSlash(entry.RelativePath), ProviderItemID: entry.ProviderID, Size: entry.Size, ModifiedAt: entry.ModifiedAt.UTC()}
}

func deletionItemsFromWrite(write catalogDeletionWrite) []mediaCatalogDeletionItem {
	items := make([]mediaCatalogDeletionItem, 0, len(write.Entries)+len(write.Assets))
	for _, entry := range write.Entries {
		items = append(items, deletionItemFromEntry(entry))
	}
	for _, asset := range write.Assets {
		items = append(items, mediaCatalogDeletionItem{SourceAssetID: asset.ID, RelativePath: filepath.ToSlash(asset.RelativePath), ProviderItemID: asset.ProviderID, Size: asset.Size, ModifiedAt: asset.ModifiedAt.UTC()})
	}
	return items
}

func (state mediaCatalogDeletionState) completed(item mediaCatalogDeletionItem) bool {
	if item.SourceAssetID != 0 {
		return state.CompletedAssets[item.SourceAssetID]
	}
	return state.Completed[item.EntryID]
}

func (state mediaCatalogDeletionState) complete(item mediaCatalogDeletionItem) {
	if item.SourceAssetID != 0 {
		state.CompletedAssets[item.SourceAssetID] = true
	} else {
		state.Completed[item.EntryID] = true
	}
}

func (state mediaCatalogDeletionState) completedCount() int {
	return len(state.Completed) + len(state.CompletedAssets)
}
func catalogDeletionTitle(entries []models.MediaLibraryEntry) string {
	if len(entries) == 0 {
		return ""
	}
	if strings.TrimSpace(entries[0].SeriesTitle) != "" {
		return entries[0].SeriesTitle
	}
	return entries[0].Title
}
func catalogWorkHash(workKey string) string {
	sum := sha256.Sum256([]byte(workKey))
	return hex.EncodeToString(sum[:8])
}
func catalogDeletionDigest(entries []models.MediaLibraryEntry) string {
	copyEntries := append([]models.MediaLibraryEntry(nil), entries...)
	sort.Slice(copyEntries, func(i, j int) bool { return copyEntries[i].ID < copyEntries[j].ID })
	h := sha256.New()
	for _, entry := range copyEntries {
		recognition := uint(0)
		if entry.RecognitionID != nil {
			recognition = *entry.RecognitionID
		}
		_, _ = fmt.Fprintf(h, "%d\x00%s\x00%s\x00%d\x00%d\x00%d\x00%s\x00%s\x00%s\x00%s\x00%s\x00%d\x00%d\n",
			entry.ID, filepath.ToSlash(entry.RelativePath), entry.ProviderID, entry.Size, entry.ModifiedAt.UTC().UnixNano(), recognition,
			entry.WorkKey, entry.MediaType, entry.Title, optionalInt64String(entry.TMDBID), entry.MatchStatus, entry.LastGeneration, entry.UpdatedAt.UTC().UnixNano())
	}
	return hex.EncodeToString(h.Sum(nil))
}

func catalogDeletionBoundaryDigest(library models.MediaLibrary, storage models.Storage) string {
	connectionID := uint(0)
	if storage.ConnectionID != nil {
		connectionID = *storage.ConnectionID
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d\x00%d\x00%s\x00%s\x00%d\x00%s\x00%s",
		library.ID, library.StorageID, filepath.ToSlash(library.RelativeRoot), library.ProviderRootID,
		storage.ID, storage.Type, strings.TrimSpace(storage.RootPath)+"\x00"+fmt.Sprint(connectionID))))
	return hex.EncodeToString(sum[:])
}

func optionalInt64String(value *int64) string {
	if value == nil {
		return ""
	}
	return fmt.Sprint(*value)
}
func snapshotMatchesDeletion(items []mediaCatalogDeletionItem, write catalogDeletionWrite) bool {
	planned := deletionItemsFromWrite(write)
	if len(items) != len(planned) {
		return false
	}
	type identity struct{ entry, asset uint }
	byID := make(map[identity]mediaCatalogDeletionItem, len(planned))
	for _, item := range planned {
		byID[identity{item.EntryID, item.SourceAssetID}] = item
	}
	for _, item := range items {
		key := identity{item.EntryID, item.SourceAssetID}
		current, ok := byID[key]
		if !ok || current.RelativePath != item.RelativePath || current.ProviderItemID != item.ProviderItemID || current.Size != item.Size || current.ModifiedAt.UTC().UnixNano() != item.ModifiedAt.UTC().UnixNano() {
			return false
		}
		delete(byID, key)
	}
	return true
}
func catalogLocalDeletionRoot(storage models.Storage, library models.MediaLibrary) (string, error) {
	root, err := medialibrary.ResolveRoot(storage.RootPath, library.RelativeRoot)
	if err != nil {
		return "", err
	}
	return (storagefs.LocalDriver{}).CanonicalizeRoot(root)
}
func catalogLocalDeletionTarget(root, relative string) (string, error) {
	relative = filepath.FromSlash(strings.TrimPrefix(filepath.ToSlash(relative), "/"))
	target := filepath.Join(root, relative)
	if ensureWithin(root, target) != nil {
		return "", errors.New("path outside library root")
	}
	return target, nil
}
func (s *MediaLibraryService) persistCatalogDeletionState(id string, state mediaCatalogDeletionState) error {
	raw, _ := json.Marshal(state)
	return s.db.Model(&models.MediaCatalogDeletionPreview{}).Where("id = ?", id).Updates(map[string]any{"state_json": string(raw), "updated_at": time.Now().UTC()}).Error
}
func (s *MediaLibraryService) catalogSTRMImpact(libraryID uint, entries []models.MediaLibraryEntry) int64 {
	if len(entries) == 0 {
		return 0
	}
	sourceIdentities := make([]string, 0, len(entries))
	for _, entry := range entries {
		sourceIdentities = append(sourceIdentities, fmt.Sprintf("entry:%d", entry.ID))
	}
	var count int64
	if len(sourceIdentities) > 0 {
		_ = s.db.Model(&models.MediaArtifact{}).Where("library_id = ? AND source_identity IN ? AND kind = ? AND active = ?", libraryID, sourceIdentities, models.MediaArtifactKindSTRM, true).Count(&count).Error
	}
	return count
}
func (s *MediaLibraryService) wakeCatalogDeletionReconcile(libraryID uint) {
	s.mu.Lock()
	handle, ok := s.supervisors[libraryID]
	s.mu.Unlock()
	if !ok {
		return
	}
	select {
	case handle.wake <- struct{}{}:
	default:
	}
}
