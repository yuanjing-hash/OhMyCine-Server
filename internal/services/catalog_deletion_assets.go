package services

import (
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	"gorm.io/gorm"
)

// Source sidecars have their own identities. Use the same filename associations
// as library organization, retaining assets shared with another work.
func catalogDeletionWorkAssets(reader *CatalogReader, libraryID uint, workKey string, entries []models.MediaLibraryEntry) ([]models.MediaLibrarySourceAsset, error) {
	directories := map[string]bool{}
	for _, entry := range entries {
		directory := path.Dir(filepath.ToSlash(entry.RelativePath))
		directories[directory] = true
		for directory != "/" && directory != "." {
			directory = path.Dir(directory)
			if directory != "/" && directory != "." {
				directories[directory] = true
			}
		}
	}
	var assets []models.MediaLibrarySourceAsset
	for directory := range directories {
		prefix := escapeLike(strings.TrimSuffix(directory, "/") + "/")
		directFiles := func(query *gorm.DB) *gorm.DB {
			return query.Where("library_id=? AND relative_path LIKE ? ESCAPE '\\' AND relative_path NOT LIKE ? ESCAPE '\\'", libraryID, prefix+"%", prefix+"%/%")
		}
		var neighbors []models.MediaLibraryEntry
		if err := directFiles(reader.Entries()).Select("id", "relative_path", "work_key", "media_type").Find(&neighbors).Error; err != nil {
			return nil, err
		}
		candidates := make([]structurePlanCandidate, 0, len(neighbors))
		for _, entry := range neighbors {
			source := safeStructurePath(entry.RelativePath)
			candidates = append(candidates, structurePlanCandidate{source: source, target: source, workKey: entry.WorkKey})
		}
		associations := buildStructureAssociationIndex(candidates, neighbors)
		// Series/season metadata can live above the videos. Only a directory
		// containing this work alone owns those generic sidecars; never the root.
		genericOwned := directory != "/" && directory != "."
		if genericOwned {
			var other []models.MediaLibraryEntry
			if err := reader.Entries().Select("id").Where("library_id=? AND relative_path LIKE ? ESCAPE '\\' AND work_key<>?", libraryID, prefix+"%", workKey).Limit(1).Find(&other).Error; err != nil {
				return nil, err
			}
			genericOwned = len(other) == 0
		}
		var batch []models.MediaLibrarySourceAsset
		err := directFiles(reader.SourceAssets()).Where("active=?", true).FindInBatches(&batch, 256, func(_ *gorm.DB, _ int) error {
			for _, asset := range batch {
				matches := structureSidecarVideoMatches(safeStructurePath(asset.RelativePath), associations)
				owned := len(matches) > 0
				for _, video := range matches {
					if video.workKey != workKey {
						owned = false
						break
					}
				}
				if len(matches) == 0 {
					owned = genericOwned && catalogDeletionDirectorySidecar(asset.RelativePath)
				}
				if owned {
					assets = append(assets, asset)
					if len(assets)+len(entries) > maxReorganizationItems {
						return ErrCatalogBudget
					}
				}
			}
			return nil
		}).Error
		if err != nil {
			return nil, err
		}
	}
	sort.Slice(assets, func(i, j int) bool { return assets[i].ID < assets[j].ID })
	return assets, nil
}

func catalogDeletionDirectorySidecar(relative string) bool {
	name := strings.ToLower(path.Base(relative))
	extension := path.Ext(name)
	stem := strings.TrimSuffix(name, extension)
	if extension == ".nfo" {
		return stem == "tvshow" || stem == "season" || stem == "movie"
	}
	switch extension {
	case ".jpg", ".jpeg", ".png", ".webp":
		switch stem {
		case "poster", "folder", "cover", "fanart", "backdrop", "banner", "landscape", "clearlogo", "clearart", "disc":
			return true
		}
		if strings.HasPrefix(stem, "season") && strings.HasSuffix(stem, "-poster") {
			season, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(stem, "season"), "-poster"))
			return err == nil && season >= 0
		}
	}
	return false
}
