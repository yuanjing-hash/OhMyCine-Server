package httpserver

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/yuanjing-hash/OhMyCine-Server/internal/authz"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/services"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/cloud"
)

type playerSidecarDriver struct {
	routerCloudDriver
	files []cloud.Item
}

func (d *playerSidecarDriver) List(ctx context.Context, parent string, page cloud.PageRequest) (cloud.Page, error) {
	if parent != "root-1" {
		return d.routerCloudDriver.List(ctx, parent, page)
	}
	video, _ := d.Stat(ctx, "video-1")
	return cloud.Page{Items: append([]cloud.Item{video}, d.files...)}, nil
}

func (d *playerSidecarDriver) Stat(ctx context.Context, id string) (cloud.Item, error) {
	for _, file := range d.files {
		if file.ID == id {
			return file, nil
		}
	}
	return d.routerCloudDriver.Stat(ctx, id)
}

func (d *playerSidecarDriver) OpenRead(ctx context.Context, request cloud.ReadRequest) (cloud.ReadResult, error) {
	file, err := d.Stat(ctx, request.FileID)
	if err != nil {
		return cloud.ReadResult{}, err
	}
	return cloud.ReadResult{Body: io.NopCloser(strings.NewReader(file.Name)), TotalSize: &file.Size}, nil
}

func TestPlayerPlaybackCheckHTTPContract(t *testing.T) {
	driver := &playerSidecarDriver{}
	client := newTestClient(t, driver)
	client.setup(t)
	var owner models.User
	if err := client.db.Where("username_normalized=?", "owner").First(&owner).Error; err != nil {
		t.Fatal(err)
	}
	createRouterSignedArtifact(t, client, services.Actor{User: owner, Permissions: map[string]struct{}{authz.PermissionConnectionsCreate: {}, authz.PermissionConnectionsRead: {}}})
	var entry models.MediaLibraryEntry
	if err := client.db.First(&entry).Error; err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/player/media-entries/" + uintString(entry.ID) + "/stream?check=1"
	status, _, _ := client.playerRequest(t, http.MethodGet, path, "", nil)
	if status != http.StatusUnauthorized {
		t.Fatalf("anonymous check=%d", status)
	}
	browser := httptest.NewRequest(http.MethodGet, path, nil)
	browser.AddCookie(client.cookie)
	w := httptest.NewRecorder()
	client.router.ServeHTTP(w, browser)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("browser cookie crossed Player boundary=%d", w.Code)
	}
	status, envelope, _ := client.playerRequest(t, http.MethodPost, "/api/v1/player/auth/login", "", map[string]any{"username": "owner", "password": "strong-owner-password", "device_id": "playback-check-fixture", "device_name": "Fixture"})
	var login struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(envelope.Data, &login); err != nil || status != http.StatusOK || login.AccessToken == "" {
		t.Fatal("fixture login failed")
	}
	status, envelope, _ = client.playerRequest(t, http.MethodGet, "/api/v1/player/bootstrap", login.AccessToken, nil)
	var bootstrap struct {
		Capabilities []string `json:"capabilities"`
	}
	if err := json.Unmarshal(envelope.Data, &bootstrap); err != nil || status != 200 || !containsString(bootstrap.Capabilities, "playback_check_v1") || !containsString(bootstrap.Capabilities, "player_sidecar_subtitles_v1") {
		t.Fatal("capability missing")
	}
	t.Run("live 115 subtitles without rescanning", func(t *testing.T) {
		url := "/api/v1/player/media-entries/" + uintString(entry.ID) + "/subtitles"
		if status, _, _ := client.playerRequest(t, http.MethodGet, url, "", nil); status != http.StatusUnauthorized {
			t.Fatal("anonymous subtitle list")
		}
		for _, name := range []string{"Movie.srt", "MOVIE.ASS", "Movie.zh-Hans.forced.idx", "Movie.zh-Hans.forced.sub", "Movie.en.idx", "Movie.4K.srt", "Movie.S01E02.srt", "Movie.nfo", "Movie2.ass"} {
			driver.files = append(driver.files, cloud.Item{ID: "private-" + name, Name: name, ParentID: "root-1", Size: int64(len(name))})
		}
		status, response, headers := client.playerRequest(t, http.MethodGet, url, login.AccessToken, nil)
		var data struct {
			Version   int
			Subtitles []services.PlayerSubtitleTrack
		}
		if err := json.Unmarshal(response.Data, &data); err != nil || status != 200 || headers.Get("Cache-Control") != "no-store" || strings.Contains(string(response.Data), "private-") || data.Version != 1 || len(data.Subtitles) != 3 {
			t.Fatalf("list %d: %s", status, response.Data)
		}
		read := func(track string) *httptest.ResponseRecorder {
			request := httptest.NewRequest(http.MethodGet, url+"/"+track, nil)
			request.Header.Set("Authorization", "Bearer "+login.AccessToken)
			w := httptest.NewRecorder()
			client.router.ServeHTTP(w, request)
			return w
		}
		keys := map[string]string{}
		for _, track := range data.Subtitles {
			keys[track.Format] = track.ID
		}
		keys["sub"] = keys["idx"]
		for ext, name := range map[string]string{"srt": "Movie.srt", "ass": "MOVIE.ASS", "idx": "Movie.zh-Hans.forced.idx", "sub": "Movie.zh-Hans.forced.sub"} {
			w := read(keys[ext] + "." + ext)
			if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || w.Body.String() != name {
				t.Fatalf("reading %s: %d %q", ext, w.Code, w.Body.String())
			}
		}
		driver.files[3].ID = "replaced"
		if read(keys["idx"]+".idx").Code != http.StatusNotFound || read(keys["srt"]+".ass").Code != http.StatusNotFound {
			t.Fatal("accepted stale pair or mismatched format")
		}
	})
	// The check mode must not turn into a 302 or leak upstream media/location.
	for _, provider := range []string{models.StorageTypePan115, models.StorageTypeLocal} {
		var library models.MediaLibrary
		if err := client.db.First(&library, entry.LibraryID).Error; err != nil {
			t.Fatal(err)
		}
		if err := client.db.Model(&models.Storage{}).Where("id=?", library.StorageID).Update("type", provider).Error; err != nil {
			t.Fatal(err)
		}
		status, envelope, headers := client.playerRequest(t, http.MethodGet, path, login.AccessToken, nil)
		if status != 200 || envelope.Code != 0 || string(envelope.Data) != `{"ready":true,"version":1}` || headers.Get("Location") != "" || headers.Get("Cache-Control") != "no-store" || headers.Get("Content-Range") != "" {
			t.Fatalf("metadata contract provider=%s status=%d data=%s", provider, status, envelope.Data)
		}
	}
	if err := client.db.Model(&models.MediaLibrary{}).Where("id=?", entry.LibraryID).Update("enabled", false).Error; err != nil {
		t.Fatal(err)
	}
	status, _, headers := client.playerRequest(t, http.MethodGet, path, login.AccessToken, nil)
	if status == 200 || headers.Get("Location") != "" {
		t.Fatal("disabled library check succeeded")
	}
}
