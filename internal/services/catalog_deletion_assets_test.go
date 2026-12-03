package services

import (
	"context"
	"encoding/json"
	"path"
	"slices"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/medialibrary"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	cloudpkg "github.com/yuanjing-hash/OhMyCine-Server/pkg/cloud"
	"gorm.io/gorm"
)

func TestCatalogDeletionIncludesOwnedSidecarsAndCloudCleanup(t *testing.T) {
	for _, versioned := range []bool{false, true} {
		name := "legacy"
		if versioned {
			name = "versioned"
		}
		t.Run(name, func(t *testing.T) {
			f := newPan115CatalogDeletionFixture(t, 2)
			ctx := context.Background()
			f.library.CloudEmptyCleanupEnabled = true
			f.library.BaselineGeneration = 1
			if err := f.service.db.Save(&f.library).Error; err != nil {
				t.Fatal(err)
			}
			// The shared transfer fixture leaves a queued download Job behind
			// although its download row is completed. Complete its real queue
			// lease so this scenario has no unfinished download/import.
			downloadClaim, err := f.queue.Claim([]string{"download"})
			if err != nil || downloadClaim == nil {
				t.Fatalf("download claim=%+v err=%v", downloadClaim, err)
			}
			if err := f.queue.Complete(downloadClaim.Job.ID, downloadClaim.LeaseToken); err != nil {
				t.Fatal(err)
			}
			var storage models.Storage
			if err := f.service.db.First(&storage, f.library.StorageID).Error; err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			scan := models.MediaLibraryScanRun{LibraryID: f.library.ID, Generation: 1, Kind: "full", Status: "success", StartedAt: now, CatalogPublishedAt: &now, CheckpointJSON: "{}"}
			if err := f.service.db.Create(&scan).Error; err != nil {
				t.Fatal(err)
			}
			paths := medialibrary.Result{}
			for _, dir := range []cloudpkg.TreeEntry{
				{Item: cloudpkg.Item{ID: "show", ParentID: f.library.ProviderRootID, Name: "Show", IsDir: true}, RelativePath: "/Show"},
				{Item: cloudpkg.Item{ID: "season", ParentID: "show", Name: "Season01", IsDir: true}, RelativePath: "/Show/Season01"},
				{Item: cloudpkg.Item{ID: "shared", ParentID: f.library.ProviderRootID, Name: "Shared", IsDir: true}, RelativePath: "/Shared"},
			} {
				f.driver.items[dir.ID] = dir.Item
				paths.Directories = append(paths.Directories, dir)
			}
			for index, relative := range []string{"/Show/Season01/Delete-A.mkv", "/Shared/Delete-B.mkv"} {
				entry := &f.entries[index]
				entry.RelativePath = relative
				if err := f.service.db.Save(entry).Error; err != nil {
					t.Fatal(err)
				}
				item := f.driver.items[entry.ProviderID]
				item.ParentID = []string{"season", "shared"}[index]
				f.driver.items[item.ID] = item
				paths.Files = append(paths.Files, medialibrary.File{ProviderID: item.ID, RelativePath: relative})
			}
			other := models.MediaLibraryEntry{LibraryID: f.library.ID, RelativePath: "/Shared/Delete-B.mp4", ProviderID: "other-video", WorkKey: "movie:other", Size: 10}
			if err := f.service.db.Create(&other).Error; err != nil {
				t.Fatal(err)
			}
			f.driver.items[other.ProviderID] = cloudpkg.Item{ID: other.ProviderID, ParentID: "shared", Name: "Delete-B.mp4", Size: other.Size}
			assets := []models.MediaLibrarySourceAsset{
				{ProviderID: "owned-subtitle", ParentProviderID: "season", RelativePath: "/Show/Season01/Delete-A.zh.ass"},
				{ProviderID: "owned-nfo", ParentProviderID: "show", RelativePath: "/Show/tvshow.nfo"},
				{ProviderID: "owned-season-poster", ParentProviderID: "show", RelativePath: "/Show/season01-poster.jpg"},
				{ProviderID: "shared-subtitle", ParentProviderID: "shared", RelativePath: "/Shared/Delete-B.srt"},
				{ProviderID: "shared-poster", ParentProviderID: "shared", RelativePath: "/Shared/poster.jpg"},
			}
			for index := range assets {
				asset := &assets[index]
				asset.LibraryID, asset.Active, asset.Size = f.library.ID, true, 1
				asset.Name, asset.Extension = path.Base(asset.RelativePath), path.Ext(asset.RelativePath)
				if err := f.service.db.Create(asset).Error; err != nil {
					t.Fatal(err)
				}
				f.driver.items[asset.ProviderID] = cloudpkg.Item{ID: asset.ProviderID, ParentID: asset.ParentProviderID, Name: asset.Name, Size: asset.Size}
				paths.Assets = append(paths.Assets, medialibrary.SourceAsset{ProviderID: asset.ProviderID, ParentProviderID: asset.ParentProviderID, RelativePath: asset.RelativePath})
			}
			if err := stageProviderPaths(ctx, f.service.db, f.library, storage, paths, scan); err != nil {
				t.Fatal(err)
			}
			if err := f.service.db.Transaction(func(tx *gorm.DB) error {
				return persistProviderPathsTx(tx, f.library, storage, paths, scan.StartedAt, scan.ID)
			}); err != nil {
				t.Fatal(err)
			}
			artifacts := NewMediaArtifactService(f.service.db, f.queue, nil, zerolog.Nop())
			artifacts.SetConnectionService(f.service.connections)
			f.service.SetArtifactService(artifacts)
			if versioned {
				store := deletionSnapshotStore(t, f.service.db, f.library, append(f.entries, other), assets)
				f.service.SetCatalogSnapshotStore(store)
				artifacts.SetCatalogSnapshotStore(store)
			}
			preview := f.preview(t)
			if preview.FileCount != 5 || preview.TotalBytes != 204 {
				t.Fatalf("incomplete source preview: %+v", preview)
			}
			f.driver.recycleFailID = "owned-subtitle"
			if _, err := f.service.ConfirmCatalogDeletion(ctx, f.actor, f.library.ID, f.work, preview.ConfirmationToken, RequestContext{}); ErrorCode(err) != CodeMediaCatalogDeletionPartial {
				t.Fatalf("subtitle failure=%v", err)
			}
			status, err := f.service.CatalogDeletionStatus(ctx, f.actor, f.library.ID, f.work, preview.DeletionID)
			if err != nil || status.ProcessedFiles != 2 || status.TotalFiles != 5 {
				t.Fatalf("partial progress=%+v err=%v", status, err)
			}
			f.driver.recycleFailID = ""
			resumed := f.preview(t)
			if resumed.DeletionID != preview.DeletionID {
				t.Fatal("partial deletion changed physical owner")
			}
			result, err := f.service.ConfirmCatalogDeletion(ctx, f.actor, f.library.ID, f.work, resumed.ConfirmationToken, RequestContext{})
			if err != nil || result.RemovedFiles != 5 || result.MissingFiles != 0 {
				t.Fatalf("result=%+v err=%v", result, err)
			}
			if !slices.Equal(f.driver.recycled, []string{f.entries[0].ProviderID, f.entries[1].ProviderID, "owned-subtitle", "owned-nfo", "owned-season-poster"}) {
				t.Fatalf("physical deletion scope/replay=%v", f.driver.recycled)
			}
			if err := f.service.withCatalogRead(ctx, []uint{f.library.ID}, func(_ *gorm.DB, reader *CatalogReader) error {
				var remaining []models.MediaLibrarySourceAsset
				if err := reader.SourceAssets().Where("library_id=? AND active=?", f.library.ID, true).Order("id").Find(&remaining).Error; err != nil {
					return err
				}
				if len(remaining) != 2 || remaining[0].ProviderID != "shared-subtitle" || remaining[1].ProviderID != "shared-poster" {
					t.Fatalf("remaining source assets=%+v", remaining)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			var run models.MediaArtifactRun
			if err := f.service.db.Where("library_id=?", f.library.ID).First(&run).Error; err != nil {
				t.Fatal(err)
			}
			var policy mediaArtifactPolicy
			if err := json.Unmarshal([]byte(run.PolicyJSON), &policy); err != nil || policy.TargetKind != artifactTargetCloudCleanup || len(policy.CloudCleanupDirectories) != 3 {
				t.Fatalf("cleanup policy=%+v err=%v", policy, err)
			}
			claim, err := f.queue.Claim([]string{JobTypeMediaArtifact})
			if err != nil || claim == nil {
				t.Fatalf("claim=%+v err=%v", claim, err)
			}
			worker := NewMediaArtifactWorker(artifacts).Run(ctx, workerRuntime{queue: f.queue, job: *claim}, *claim)
			if worker.ErrorCode != "" || worker.RetryAt != nil {
				t.Fatalf("cleanup=%+v", worker)
			}
			if _, remains := f.driver.items["show"]; remains {
				t.Fatal("empty source work directory was not recycled")
			}
			for _, id := range []string{f.library.ProviderRootID, "shared", "other-video", "shared-subtitle", "shared-poster"} {
				if _, remains := f.driver.items[id]; !remains {
					t.Fatalf("deleted shared/unowned source %s", id)
				}
			}
		})
	}
}
