package services

import (
	"context"
	"io"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/yuanjing-hash/OhMyCine-Server/internal/authz"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/cloud"
	"golang.org/x/text/language"
)

type PlayerSubtitleTrack struct {
	ID       string `json:"id"`
	Title    string `json:"title"`
	Format   string `json:"format"`
	Language string `json:"language,omitempty"`
}

type playerSidecars struct {
	source playerStreamSource
	reader cloud.ReadDriver
	tracks []PlayerSubtitleTrack
	files  map[string]cloud.Item
}

// Resolve siblings at playback time. A manually uploaded subtitle need not
// have been seen by a library scan or registered as an organizer asset.
func (s *SignedProxyService) playerSidecars(ctx context.Context, actor Actor, entryID uint) (playerSidecars, error) {
	var result playerSidecars
	if !actor.HasPermission(authz.PermissionMediaLibrariesRead) {
		return result, appError(CodePermissionDenied, "无权播放该媒体", nil)
	}
	source, err := s.playerStreamSource(ctx, actor, entryID)
	if err != nil {
		return result, err
	}
	result.source = source
	result.tracks = []PlayerSubtitleTrack{}
	if source.Storage.Type != models.StorageTypePan115 {
		return result, nil
	}
	if source.Storage.ConnectionID == nil || source.Entry.ProviderID == "" || s.connections == nil {
		return result, PlayerStreamUnavailableError()
	}
	_, driver, err := s.connections.driver(*source.Storage.ConnectionID)
	reader, ok := driver.(cloud.ReadDriver)
	if err != nil || !ok || driver.Provider() != cloud.ProviderPan115 {
		return result, PlayerStreamUnavailableError()
	}
	result.reader = reader
	root := source.Library.ProviderRootID
	if root == "" {
		root = source.Storage.RootPath
	}
	video, err := resolvePlaybackItem(ctx, driver, source.Storage.Type, root, source.Entry.RelativePath, source.Entry.ProviderID)
	if err != nil {
		return result, err
	}
	siblings, complete := listPan115ScopedDirectory(ctx, driver, video.ParentID)
	if !complete {
		return result, appError(CodeProxyTargetUnavailable, "暂时无法读取字幕目录", nil)
	}
	result.collect(video, siblings)
	return result, s.revalidatePlayerStreamSource(ctx, actor, source)
}

func (s *SignedProxyService) PlayerEntrySubtitles(ctx context.Context, actor Actor, entryID uint) ([]PlayerSubtitleTrack, error) {
	set, err := s.playerSidecars(cloud.WithReadClass(ctx, cloud.ReadClassInteractive), actor, entryID)
	if err != nil {
		return nil, err
	}
	return set.tracks, nil
}

// A track key selects only a freshly rediscovered companion of this entry.
// Keep the 115 download cookie and short-lived URL inside OpenRead.
func (s *SignedProxyService) OpenPlayerEntrySubtitle(ctx context.Context, actor Actor, entryID uint, track string) (io.ReadCloser, int64, error) {
	ctx = cloud.WithReadClass(ctx, cloud.ReadClassInteractive)
	set, err := s.playerSidecars(ctx, actor, entryID)
	if err != nil {
		return nil, 0, err
	}
	file, ok := set.files[track]
	if !ok {
		return nil, 0, appError(CodeNotFound, "字幕不存在或已更新", nil)
	}
	stream, err := set.reader.OpenRead(ctx, cloud.ReadRequest{FileID: file.ID})
	if err != nil || stream.Body == nil {
		return nil, 0, appError(CodeProxyTargetUnavailable, "暂时无法读取字幕", nil)
	}
	// A moved or replaced sidecar must not be served under an old selection.
	current, err := set.reader.Stat(ctx, file.ID)
	if err != nil || current.IsDir || current.ID != file.ID || current.ParentID != file.ParentID || current.Name != file.Name ||
		current.Size != file.Size || (current.SHA1 != "" && file.SHA1 != "" && !strings.EqualFold(current.SHA1, file.SHA1)) ||
		(stream.TotalSize != nil && *stream.TotalSize != file.Size) {
		stream.Body.Close()
		return nil, 0, appError(CodeNotFound, "字幕不存在或已更新", nil)
	}
	if err = s.revalidatePlayerStreamSource(ctx, actor, set.source); err != nil {
		stream.Body.Close()
		return nil, 0, err
	}
	return stream.Body, file.Size, nil
}

func subtitleFileDigest(item cloud.Item) string {
	return catalogPhysicalDigest(item.ID, item.ParentID, item.Name, strconv.FormatInt(item.Size, 10), item.SHA1, item.Revision, item.ModifiedAt.UTC().Format(time.RFC3339Nano))
}

func (set *playerSidecars) collect(video cloud.Item, siblings []cloud.Item) {
	const textLimit = 12 << 20
	const imageLimit = 128 << 20
	var files []cloud.Item
	vob := map[string]cloud.Item{}
	videos := map[string]bool{}
	stem := strings.ToLower(strings.TrimSuffix(video.Name, path.Ext(video.Name)))
	for _, f := range siblings {
		if f.IsDir || f.ParentID != video.ParentID || !safeProviderPathSegment(f.Name) || f.ID == "" {
			continue
		}
		name := strings.ToLower(f.Name)
		ext := path.Ext(name)
		if isVideoFile(name) {
			videos[strings.TrimSuffix(name, ext)] = true
			continue
		}
		limit := int64(textLimit)
		switch ext {
		case ".sup", ".mks", ".sub":
			limit = imageLimit
		case ".srt", ".ass", ".ssa", ".vtt", ".webvtt", ".idx", ".smi", ".sami", ".lrc", ".scc", ".stl", ".mpl", ".mpl2", ".aqt", ".rt", ".jss", ".pjs", ".vplayer":
		default:
			continue
		}
		if f.Size > 0 && f.Size <= limit && strings.HasPrefix(name, stem) {
			files = append(files, f)
			if ext == ".sub" || ext == ".idx" {
				vob[name] = f
			}
		}
	}
	set.files = make(map[string]cloud.Item)
	scope := catalogPhysicalDigest("player_sidecar_subtitles_v1", catalogSourceFingerprint(set.source.Library, set.source.Storage), uintID(set.source.Entry.ID), subtitleFileDigest(video))
	for _, item := range files {
		name := strings.ToLower(item.Name)
		ext := path.Ext(name)
		base := strings.TrimSuffix(name, ext)
		lang, ok := playerSubtitleSuffix(stem, base, videos)
		if !ok {
			continue
		}
		var pair cloud.Item
		if ext == ".idx" {
			pair, ok = vob[base+".sub"]
			if !ok {
				continue
			}
		} else if ext == ".sub" {
			if _, paired := vob[base+".idx"]; paired || item.Size > textLimit {
				continue
			}
		}
		id := catalogPhysicalDigest(scope, subtitleFileDigest(item), subtitleFileDigest(pair))
		set.tracks = append(set.tracks, PlayerSubtitleTrack{ID: id, Title: item.Name, Format: ext[1:], Language: lang})
		set.files[id+ext] = item
		if pair.ID != "" {
			set.files[id+".sub"] = pair
		}
	}
	sort.Slice(set.tracks, func(i, j int) bool { return set.tracks[i].Title < set.tracks[j].Title })
}

// Only language and accessibility labels may extend an exact video stem.
// A more specific video in the same directory owns its own subtitles.
func playerSubtitleSuffix(stem, base string, videos map[string]bool) (string, bool) {
	if base == stem {
		return "", true
	}
	if !strings.HasPrefix(base, stem) || !strings.ContainsRune(".-_ ", rune(base[len(stem)])) {
		return "", false
	}
	for end := len(base); end > len(stem); end-- {
		if (end == len(base) || strings.ContainsRune(".-_ ", rune(base[end]))) && videos[base[:end]] {
			return "", false
		}
	}
	var lang string
	for _, tag := range strings.FieldsFunc(base[len(stem)+1:], func(c rune) bool { return strings.ContainsRune(". []()", c) }) {
		switch tag {
		case "forced", "default", "sdh", "cc", "foreign", "强制", "默认":
			continue
		case "chs", "sc", "简中", "简体", "简体中文", "简英", "简英双语":
			tag = "zh-Hans"
		case "cht", "tc", "繁中", "繁体", "繁體", "繁体中文", "繁英":
			tag = "zh-Hant"
		case "中文", "中英", "中英双语", "双语":
			tag = "zh"
		case "英文":
			tag = "en"
		default:
			parsed, err := language.Parse(tag)
			if err != nil {
				return "", false
			}
			tag = parsed.String()
		}
		if lang == "" {
			lang = tag
		}
	}
	return lang, true
}
