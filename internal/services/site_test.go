package services

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/authz"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/credential"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/mediarecognition"
	"github.com/yuanjing-hash/OhMyCine-Server/internal/models"
	downloadpkg "github.com/yuanjing-hash/OhMyCine-Server/pkg/downloader"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/metadata/tmdb"
	sitepkg "github.com/yuanjing-hash/OhMyCine-Server/pkg/site"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/site/builtin"
)

type stubSiteAdapter struct {
	kind               string
	mu                 sync.Mutex
	testErr            map[string]error
	searchErr          map[string]error
	searchErrByKeyword map[string]error
	downloadErr        error
	downloadTorrent    []byte
	downloads          int
	downloadStarted    chan struct{}
	downloadRelease    chan struct{}
	searchTitle        string
	searchPayloadKind  sitepkg.PayloadKind
	searchSubtitle     string
	searchBases        []string
	lastConfig         sitepkg.Config
}

type stubResolverAdapter struct {
	*stubSiteAdapter
	resolved   sitepkg.Source
	resolveErr error
}

type stubPluginResourceBridge struct {
	pluginID      string
	version       string
	magnet        string
	connectionID  string
	resourceID    string
	provenanceErr error
	searchCalls   int
}

func (b *stubPluginResourceBridge) SearchResource(context.Context, PluginResourceSearchInput) (PluginResourceSearchPage, error) {
	b.searchCalls++
	return PluginResourceSearchPage{}, nil
}

func (b *stubPluginResourceBridge) ResolveResource(_ context.Context, input PluginResourceResolveInput) (PluginResourceResolveResult, error) {
	b.connectionID = input.ConnectionID
	b.resourceID = input.ResourceID
	return PluginResourceResolveResult{Magnet: b.magnet}, nil
}

func (b *stubPluginResourceBridge) ResourceProvenance(connectionID string) (string, string, error) {
	b.connectionID = connectionID
	if b.provenanceErr != nil {
		return "", "", b.provenanceErr
	}
	return b.pluginID, b.version, nil
}

func (a *stubResolverAdapter) ResolveSource(_ context.Context, _ sitepkg.Config, identity string) (sitepkg.Source, error) {
	if identity != "42" {
		return sitepkg.Source{}, sitepkg.ErrNotFound
	}
	return a.resolved, a.resolveErr
}

func (a *stubSiteAdapter) Kind() string {
	if a.kind == "" {
		return "pttime"

	}
	return a.kind
}
func (a *stubSiteAdapter) Test(_ context.Context, config sitepkg.Config) (sitepkg.Health, error) {
	a.mu.Lock()
	a.lastConfig = config
	a.mu.Unlock()
	if err := a.testErr[config.BaseURL]; err != nil {
		return sitepkg.Health{}, err
	}
	return sitepkg.Health{Status: "online", Username: "fixture-user"}, nil
}

func TestSelfHostedSiteHTTPBaseURLsAndEndpointBoundaries(t *testing.T) {
	// Torznab and PanSou are explicitly configured API services: Docker names,
	// direct IPs and custom ports must not require HTTPS or a public hostname.
	for _, kind := range []string{"torznab", "pansou_tg"} {
		t.Run(kind, func(t *testing.T) {
			for _, address := range []string{
				"http://127.0.0.1:9117/api/v2.0/indexers/all/results/torznab/",
				"http://pansou:8888/", "http://192.168.1.2:8080/api/", "https://search.example.test/api/",
			} {
				got, err := normalizeSiteBaseURL(kind, address)
				if err != nil || got != strings.TrimSuffix(address, "/") {
					t.Fatalf("configured API URL = %q, %v", got, err)
				}
			}
			for _, invalid := range []string{
				"http://user@127.0.0.1:9117/api", "http://127.0.0.1:9117/api?apikey=secret",
				"http://127.0.0.1:9117/api#fragment", "ftp://pansou:8888/api", "http:///api",
			} {
				if _, err := normalizeSiteBaseURL(kind, invalid); err == nil {
					t.Fatalf("configured API accepted invalid URL %q", invalid)
				}
			}
		})
	}
}

func TestPublicBTAndTorznabCredentialContracts(t *testing.T) {
	service, _, actor, _, _, _ := siteFixture(t)
	publicAdapter := &stubSiteAdapter{kind: "nyaa", testErr: map[string]error{}, searchErr: map[string]error{}}
	torznabAdapter := &stubSiteAdapter{kind: "torznab", testErr: map[string]error{}, searchErr: map[string]error{}}
	service.adapters["nyaa"] = publicAdapter
	service.adapters["torznab"] = torznabAdapter

	public, err := service.Create(context.Background(), actor, SiteInput{Name: "Nyaa", Kind: "nyaa", BaseURL: "https://nyaa.si", Enabled: true, Priority: 100, TimeoutSeconds: 12, RateLimitPerMinute: 12}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	if public.SiteType != "bt" || public.CredentialKind != "none" || public.CredentialConfigured {
		t.Fatalf("unexpected public BT summary: %+v", public)
	}
	if _, err := service.Create(context.Background(), actor, SiteInput{Name: "Bad Nyaa", Kind: "nyaa", BaseURL: "https://mirror.example.test", Enabled: true, Priority: 100, TimeoutSeconds: 12, RateLimitPerMinute: 12}, RequestContext{}); ErrorCode(err) != CodeSiteURLInvalid {
		t.Fatalf("custom RSS host accepted: %v", err)
	}

	const secret = "torznab-server-only-secret"
	torznab, err := service.Create(context.Background(), actor, SiteInput{Name: "Prowlarr", Kind: "torznab", BaseURL: "https://prowlarr.example.test", APIKey: secret, Enabled: true, Priority: 110, TimeoutSeconds: 12, RateLimitPerMinute: 12}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	if torznab.SiteType != "bt" || torznab.CredentialKind != "api_key" || !torznab.CredentialConfigured {
		t.Fatalf("unexpected Torznab summary: %+v", torznab)
	}
	if torznabAdapter.lastConfig.APIKey != secret {
		t.Fatal("adapter did not receive API key")
	}
	httpSite, err := service.Create(context.Background(), actor, SiteInput{Name: "Local Jackett", Kind: "torznab", BaseURL: "http://127.0.0.1:9117", APIKey: secret, Enabled: true, Priority: 110, TimeoutSeconds: 12, RateLimitPerMinute: 12}, RequestContext{})
	if err != nil || httpSite.BaseURL != "http://127.0.0.1:9117" || torznabAdapter.lastConfig.BaseURL != httpSite.BaseURL {
		t.Fatalf("HTTP Jackett create/test did not use the configured root: %+v, %v", httpSite, err)
	}
	var record models.Site
	if err := service.db.First(&record, torznab.ID).Error; err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(torznab)
	if strings.Contains(record.CredentialCiphertext, secret) || strings.Contains(string(encoded), secret) {
		t.Fatal("Torznab API key leaked")
	}
	credential, err := service.decryptCredential(record)
	if err != nil || credential.APIKey != secret || credential.Cookie != "" || credential.Passkey != "" {
		t.Fatalf("Torznab API key did not round-trip through the site AES-GCM envelope: %+v err=%v", credential, err)
	}
}

func TestBTAddressResolutionDoesNotProbeAndCreateResolvesAgain(t *testing.T) {
	service, _, actor, _, _, _ := siteFixture(t)
	adapter := &stubSiteAdapter{kind: "nyaa", testErr: map[string]error{}, searchErr: map[string]error{}}
	service.adapters["nyaa"] = adapter

	resolved, err := service.ResolveBT(actor, "https://nyaa.si/")
	if err != nil || resolved.Kind != "nyaa" || resolved.CanonicalBaseURL != "https://nyaa.si" || !resolved.Capabilities.Search {
		t.Fatalf("resolved=%+v err=%v", resolved, err)
	}
	if adapter.lastConfig.BaseURL != "" {
		t.Fatalf("resolve unexpectedly probed network with config=%+v", adapter.lastConfig)
	}
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "anime", Page: 1})
	if err != nil || len(groups) != 0 || adapter.lastConfig.BaseURL != "" {
		t.Fatalf("unconfigured built-in BT adapter was contacted: groups=%+v config=%+v err=%v", groups, adapter.lastConfig, err)
	}
	created, err := service.Create(context.Background(), actor, SiteInput{Name: "My Nyaa", Kind: "auto_bt", BaseURL: "https://nyaa.si", Enabled: true, Priority: 100, TimeoutSeconds: 12, RateLimitPerMinute: 12}, RequestContext{})
	if err != nil || created.Kind != "nyaa" || created.BaseURL != "https://nyaa.si" || !created.Capabilities.Search || adapter.lastConfig.BaseURL != "https://nyaa.si" {
		t.Fatalf("created=%+v config=%+v err=%v", created, adapter.lastConfig, err)
	}
	if _, err := service.ResolveBT(actor, "https://nyaa.si.evil.test"); ErrorCode(err) != CodeSiteBTHostUnsupported {
		t.Fatalf("lookalike host error=%v", err)
	}
	catalog, err := service.Catalog(actor)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range catalog {
		if item.Key == "nyaa" {
			t.Fatal("concrete public BT provider leaked into add catalog")
		}
	}
}
func (a *stubSiteAdapter) Search(_ context.Context, config sitepkg.Config, query sitepkg.Query) (sitepkg.Page, error) {
	a.mu.Lock()
	a.searchBases = append(a.searchBases, config.BaseURL)
	a.mu.Unlock()
	if err := a.searchErr[config.BaseURL]; err != nil {
		return sitepkg.Page{}, err
	}
	if err := a.searchErrByKeyword[query.Keyword]; err != nil {
		return sitepkg.Page{}, err
	}
	seeders, leechers := 12, 1
	title := a.searchTitle
	if title == "" {
		title = "Seven.Samurai.1954.1080p"
	}
	return sitepkg.Page{Page: query.Page, Items: []sitepkg.Result{{PayloadKind: a.searchPayloadKind, TorrentID: "42", Title: title, Subtitle: a.searchSubtitle, SizeBytes: 1024, Seeders: &seeders, Leechers: &leechers}}, HasNext: true}, nil
}

func TestSiteSearchSelectedScopeIsBoundedAndRevalidated(t *testing.T) {
	service, adapter, actor, _, _, _ := siteFixture(t)
	created := make([]SiteSummary, 0, 3)
	for index := 1; index <= 3; index++ {
		item, err := service.Create(context.Background(), actor, validSiteInput(fmt.Sprintf("Site %d", index), fmt.Sprintf("https://site-%d.example.test", index)), RequestContext{})
		if err != nil {
			t.Fatal(err)
		}
		created = append(created, item)
	}
	adapter.mu.Lock()
	adapter.searchBases = nil
	adapter.mu.Unlock()
	scope := []uint{created[0].ID, created[2].ID, created[0].ID}
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Seven Samurai", SiteIDs: scope, Page: 1})
	if err != nil || len(groups) != 2 {
		t.Fatalf("groups=%+v err=%v", groups, err)
	}
	seen := map[uint]bool{}
	for _, group := range groups {
		seen[group.SiteID] = true
	}
	if !seen[created[0].ID] || !seen[created[2].ID] || seen[created[1].ID] {
		t.Fatalf("selected scope widened: %+v", groups)
	}
	adapter.mu.Lock()
	searchedBases := append([]string(nil), adapter.searchBases...)
	adapter.mu.Unlock()
	if len(searchedBases) != 2 {
		t.Fatalf("adapter calls=%v", searchedBases)
	}
	if _, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Seven Samurai", SiteID: &created[0].ID, SiteIDs: []uint{created[2].ID}, Page: 1}); ErrorCode(err) != CodeInvalidRequest {
		t.Fatalf("mixed site scope err=%v", err)
	}
	if err := service.db.Model(&models.Site{}).Where("id = ?", created[2].ID).Update("enabled", false).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Seven Samurai", SiteIDs: []uint{created[0].ID, created[2].ID}, Page: 1}); ErrorCode(err) != CodeInvalidRequest {
		t.Fatalf("disabled selected site did not fail closed: %v", err)
	}
}

func TestSiteSearchOptionsExposeOnlySafeDiscoveryFields(t *testing.T) {
	service, _, actor, _, _, _ := siteFixture(t)
	online, err := service.Create(context.Background(), actor, validSiteInput("Online", "https://online.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	offline, err := service.Create(context.Background(), actor, validSiteInput("Offline", "https://offline.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.db.Model(&models.Site{}).Where("id = ?", offline.ID).Updates(map[string]any{"last_health_status": "offline", "last_health_error_code": CodeSiteRateLimited}).Error; err != nil {
		t.Fatal(err)
	}
	options, err := service.SearchOptions(actor)
	if err != nil || len(options) != 2 {
		t.Fatalf("options=%+v err=%v", options, err)
	}
	if options[0].ID != online.ID || !options[0].Searchable || options[1].ID != offline.ID || options[1].Searchable || options[1].Reason == "" {
		t.Fatalf("options=%+v", options)
	}
	encoded, _ := json.Marshal(options)
	for _, forbidden := range []string{"base_url", "cookie", "passkey", "server-only", "browser_service"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("search options leaked %q: %s", forbidden, encoded)
		}
	}
	foreign := actor
	delete(foreign.Permissions, authz.PermissionDiscoveryRead)
	if _, err := service.SearchOptions(foreign); ErrorCode(err) != CodePermissionDenied {
		t.Fatalf("unauthorized options err=%v", err)
	}
}

func TestPluginResourceSearchRequiresHealthyCurrentLifecycle(t *testing.T) {
	service, _, actor, _, _, _ := siteFixture(t)
	bridge := &stubPluginResourceBridge{pluginID: "org.ohmycine.lifecycle", version: "1.0.0", provenanceErr: errors.New("runtime unavailable")}
	service.SetPluginResourceBridge(bridge)
	now := service.now()
	site := models.Site{
		Name: "Plugin resource", NameNormalized: "plugin-resource-lifecycle", Kind: pluginResourceKind,
		SourceType: "plugin", PluginID: bridge.pluginID, PluginConnectionID: "resource-connection",
		BaseURL: "https://resource.example.test", Enabled: true, Priority: 100, TimeoutSeconds: 15,
		RateLimitPerMinute: 30, LastHealthStatus: "healthy", Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	if err := service.db.Create(&site).Error; err != nil {
		t.Fatal(err)
	}

	options, err := service.SearchOptions(actor)
	if err != nil || len(options) != 0 {
		t.Fatalf("options=%+v err=%v", options, err)
	}
	if _, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "test", SiteID: &site.ID, Page: 1}); ErrorCode(err) != "resource_entry_unavailable" {
		t.Fatalf("selected unavailable plugin error=%v code=%s", err, ErrorCode(err))
	}
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "test", Page: 1})
	if err != nil || len(groups) != 0 || bridge.searchCalls != 0 {
		t.Fatalf("aggregate groups=%+v calls=%d err=%v", groups, bridge.searchCalls, err)
	}

	bridge.provenanceErr = nil
	if err := service.db.Model(&models.Site{}).Where("id = ?", site.ID).Update("last_health_status", "auth_required").Error; err != nil {
		t.Fatal(err)
	}
	recovered, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "test", SiteID: &site.ID, Page: 1})
	if err != nil || len(recovered) != 1 || bridge.searchCalls != 1 {
		t.Fatalf("stale health blocked recovery: groups=%+v err=%v calls=%d", recovered, err, bridge.searchCalls)
	}
	if err := service.db.Model(&models.Site{}).Where("id = ?", site.ID).Update("last_health_status", "healthy").Error; err != nil {
		t.Fatal(err)
	}
	groups, err = service.Search(context.Background(), actor, SiteSearchInput{Keyword: "test", SiteID: &site.ID, Page: 1})
	if err != nil || len(groups) != 1 || groups[0].Status != "success" || bridge.searchCalls != 2 {
		t.Fatalf("healthy groups=%+v calls=%d err=%v", groups, bridge.searchCalls, err)
	}
}

func TestPluginManagedSiteRejectsGenericMutations(t *testing.T) {
	service, _, actor, _, _, _ := siteFixture(t)
	now := service.now()
	site := models.Site{
		Name: "Plugin resource", NameNormalized: "plugin-resource-managed", Kind: pluginResourceKind,
		SourceType: "plugin", PluginID: "org.ohmycine.managed", PluginConnectionID: "managed-connection",
		BaseURL: "https://resource.example.test", Enabled: true, Priority: 100, TimeoutSeconds: 15,
		RateLimitPerMinute: 30, LastHealthStatus: "healthy", Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	if err := service.db.Create(&site).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := service.Update(context.Background(), actor, site.ID, SiteUpdateInput{Revision: 1}, RequestContext{}); ErrorCode(err) != CodeSiteManagedByPlugin {
		t.Fatalf("update error=%v code=%s", err, ErrorCode(err))
	}
	if _, err := service.Test(context.Background(), actor, site.ID, RequestContext{}); ErrorCode(err) != CodeSiteManagedByPlugin {
		t.Fatalf("test error=%v code=%s", err, ErrorCode(err))
	}
	if err := service.Delete(actor, site.ID, RequestContext{}); ErrorCode(err) != CodeSiteManagedByPlugin {
		t.Fatalf("delete error=%v code=%s", err, ErrorCode(err))
	}
	var count int64
	if err := service.db.Model(&models.Site{}).Where("id = ?", site.ID).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("managed site count=%d err=%v", count, err)
	}
}
func (a *stubSiteAdapter) Download(_ context.Context, _ sitepkg.Config, torrentID string) ([]byte, string, error) {
	if a.downloadStarted != nil {
		select {
		case a.downloadStarted <- struct{}{}:
		default:
		}
	}
	if a.downloadRelease != nil {
		<-a.downloadRelease
	}
	if a.downloadErr != nil {
		return nil, "", a.downloadErr
	}
	if torrentID != "42" {
		return nil, "", sitepkg.ErrNotFound
	}
	a.mu.Lock()
	a.downloads++
	a.mu.Unlock()
	if a.downloadTorrent != nil {
		return append([]byte(nil), a.downloadTorrent...), "fixture.torrent", nil
	}
	return []byte("d4:infod4:name4:testee"), "seven-samurai.torrent", nil
}

func siteFixture(t *testing.T) (*SiteService, *stubSiteAdapter, Actor, *credential.Store, *DownloadService, *DownloaderService) {
	t.Helper()
	downloads, downloaders, queue, actor, _ := downloadFixture(t)
	actor.Permissions[authz.PermissionSystemAdmin] = struct{}{}
	actor.Permissions[authz.PermissionDiscoveryRead] = struct{}{}
	for _, code := range []string{authz.PermissionSitesRead, authz.PermissionSitesCreate, authz.PermissionSitesUpdate, authz.PermissionSitesTest, authz.PermissionSitesDelete} {
		actor.Permissions[code] = struct{}{}
	}
	persistFixtureAuthority(t, queue.db, actor)
	store, err := credential.Open(filepath.Join(t.TempDir(), "site-credentials.key"), "")
	if err != nil {
		t.Fatal(err)
	}
	adapter := &stubSiteAdapter{testErr: map[string]error{}, searchErr: map[string]error{}}
	stagingRoot := t.TempDir()
	staging := models.Storage{Name: "PT staging", NameNormalized: "pt-staging", Type: models.StorageTypeLocal, RootPath: stagingRoot, RootPathNormalized: strings.ToLower(stagingRoot), Enabled: true, Capabilities: `{}`}
	if err := queue.db.Create(&staging).Error; err != nil {
		t.Fatal(err)
	}
	configureDownloadStaging(t, queue, staging.ID)
	service := NewSiteServiceWithAdapters(queue.db, queue.audit, store, downloads, []sitepkg.Adapter{adapter}, zerolog.Nop())
	return service, adapter, actor, store, downloads, downloaders
}

func validSiteInput(name, baseURL string) SiteInput {
	return SiteInput{Name: name, Kind: "pttime", BaseURL: baseURL, Cookie: "uid=1; token=server-only-secret", Passkey: "passkey-server-only", Enabled: true, Priority: 100, TimeoutSeconds: 12, RateLimitPerMinute: 120}
}

func TestSiteCredentialsAreEncryptedAndRedacted(t *testing.T) {
	service, _, actor, store, _, _ := siteFixture(t)
	input := validSiteInput("PTTime", "https://one.example.test")
	input.BrowserEmulation = true
	input.BrowserServiceURL = "http://solver.internal.example:8191"
	created, err := service.Create(context.Background(), actor, input, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	var record models.Site
	if err := service.db.First(&record, created.ID).Error; err != nil {
		t.Fatal(err)
	}
	if record.CredentialCiphertext == "" || strings.Contains(record.CredentialCiphertext, "server-only") {
		t.Fatalf("credential was not encrypted: %q", record.CredentialCiphertext)
	}
	plaintext, err := store.Decrypt(siteCredentialPurpose(record.ID, record.Kind), record.CredentialCiphertext)
	if err != nil || !strings.Contains(plaintext, "server-only-secret") {
		t.Fatalf("decrypt err=%v plaintext=%q", err, plaintext)
	}
	encoded, err := json.Marshal(created)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"server-only-secret", "passkey-server-only", "credential_ciphertext", "Cookie", "Passkey", input.BrowserServiceURL, "browser_service_url"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("summary leaked %q: %s", forbidden, encoded)
		}
	}
	if !strings.Contains(string(encoded), `"base_url"`) || strings.Contains(string(encoded), `"BaseURL"`) {
		t.Fatalf("summary uses unstable JSON contract: %s", encoded)
	}
	if !created.BrowserServiceConfigured || !created.CredentialConfigured || !created.CookieConfigured || !created.PasskeyConfigured || created.APIKeyConfigured {
		t.Fatalf("unexpected configured fields: %+v", created)
	}
	cleared, err := service.Update(context.Background(), actor, created.ID, SiteUpdateInput{Revision: created.Revision, ClearPasskey: true}, RequestContext{})
	if err != nil || !cleared.CredentialConfigured || !cleared.CookieConfigured || cleared.PasskeyConfigured || cleared.APIKeyConfigured {
		t.Fatalf("unexpected cookie-only flags: %+v err=%v", cleared, err)
	}
	invalid := input
	invalid.Name, invalid.BrowserServiceURL = "Invalid browser URL", "file:///tmp/browser"
	if _, err := service.Create(context.Background(), actor, invalid, RequestContext{}); ErrorCode(err) != CodeSiteURLInvalid {
		t.Fatalf("invalid browser service URL err=%v", err)
	}
	if err := service.db.Model(&models.Site{}).Where("id = ?", created.ID).Update("credential_ciphertext", "not-a-valid-envelope").Error; err != nil {
		t.Fatal(err)
	}
	items, err := service.List(actor)
	if err != nil || len(items) != 1 || !items[0].CredentialConfigured || items[0].CookieConfigured || items[0].PasskeyConfigured || items[0].APIKeyConfigured {
		t.Fatalf("decrypt failure did not fail closed: items=%+v err=%v", items, err)
	}
}

func TestSiteCandidateUpdateFailureRetainsOldCredential(t *testing.T) {
	service, adapter, actor, _, _, _ := siteFixture(t)
	created, err := service.Create(context.Background(), actor, validSiteInput("PTTime", "https://one.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	var before models.Site
	if err := service.db.First(&before, created.ID).Error; err != nil {
		t.Fatal(err)
	}
	failedURL := "https://failed.example.test"
	badCookie := "uid=2; token=rejected"
	adapter.testErr[failedURL] = sitepkg.ErrAuthentication
	if _, err := service.Update(context.Background(), actor, created.ID, SiteUpdateInput{BaseURL: &failedURL, Cookie: &badCookie, Revision: created.Revision}, RequestContext{}); ErrorCode(err) != CodeSiteAuthentication {
		t.Fatalf("err=%v code=%s", err, ErrorCode(err))
	}
	var after models.Site
	if err := service.db.First(&after, created.ID).Error; err != nil {
		t.Fatal(err)
	}
	if after.BaseURL != before.BaseURL || after.CredentialCiphertext != before.CredentialCiphertext || after.Revision != before.Revision {
		t.Fatalf("candidate failure mutated record: before=%+v after=%+v", before, after)
	}
}

func TestSiteCanDisableWhileUnavailableButMustProbeBeforeReenable(t *testing.T) {
	service, adapter, actor, _, _, _ := siteFixture(t)
	created, err := service.Create(context.Background(), actor, validSiteInput("PTTime", "https://one.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	adapter.testErr[created.BaseURL] = sitepkg.ErrUnavailable
	disabled := false
	updated, err := service.Update(context.Background(), actor, created.ID, SiteUpdateInput{Enabled: &disabled, Revision: created.Revision}, RequestContext{})
	if err != nil || updated.Enabled || updated.Revision != created.Revision+1 {
		t.Fatalf("disable result=%+v err=%v", updated, err)
	}
	enabled := true
	if _, err := service.Update(context.Background(), actor, created.ID, SiteUpdateInput{Enabled: &enabled, Revision: updated.Revision}, RequestContext{}); ErrorCode(err) != CodeSiteUnavailable {
		t.Fatalf("reenable without successful probe err=%v", err)
	}
	var record models.Site
	if err := service.db.First(&record, created.ID).Error; err != nil || record.Enabled {
		t.Fatalf("failed reenable mutated site: enabled=%v err=%v", record.Enabled, err)
	}
}

func TestSiteSearchIsolatesFailuresAndBindsClaimsToActor(t *testing.T) {
	service, adapter, actor, _, _, _ := siteFixture(t)
	var businessLog bytes.Buffer
	service.log = zerolog.New(zerolog.SyncWriter(&businessLog)).With().Timestamp().Logger()
	for _, input := range []SiteInput{validSiteInput("Working", "https://working.example.test"), validSiteInput("Broken", "https://broken.example.test")} {
		if _, err := service.Create(context.Background(), actor, input, RequestContext{}); err != nil {
			t.Fatal(err)
		}
	}
	adapter.searchErr["https://broken.example.test"] = sitepkg.ErrUnavailable
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "七武士", Page: 1})
	if err != nil || len(groups) != 2 {
		t.Fatalf("groups=%+v err=%v", groups, err)
	}
	var token string
	statuses := map[string]string{}
	for _, group := range groups {
		statuses[group.SiteName] = group.Status
		if len(group.Items) == 1 {
			token = group.Items[0].Token
			if group.Items[0].PayloadKind != sitepkg.PayloadUnknown || group.Items[0].ContentInspection {
				t.Fatal("legacy adapter advertised content inspection")
			}
		}
	}
	if statuses["Working"] != "success" || statuses["Broken"] != "error" || token == "" {
		t.Fatalf("statuses=%v token=%q", statuses, token)
	}
	queries := businessRecords(t, &businessLog, "event_code", "site.query.finish")
	if len(queries) != 2 || len(adapter.searchBases) != 2 {
		t.Fatalf("failed search observation changed call counts: logs=%d calls=%d", len(queries), len(adapter.searchBases))
	}
	for _, query := range queries {
		if query["outcome"] == "failed" {
			for _, unknown := range []string{"raw_results", "result_count", "skipped_count"} {
				if value, ok := query[unknown]; ok {
					t.Fatalf("failed query fabricated %s=%v", unknown, value)
				}
			}
		}
	}
	if _, err := service.resolveClaim(token, actor.User.ID+1); ErrorCode(err) != CodeSiteResultExpired {
		t.Fatalf("cross-actor token err=%v", err)
	}
	service.now = func() time.Time { return time.Now().UTC().Add(ptResultTTL + time.Second) }
	if _, err := service.resolveClaim(token, actor.User.ID); ErrorCode(err) != CodeSiteResultExpired {
		t.Fatalf("expired token err=%v", err)
	}
}

func TestSiteResultRecognitionUsesServerClaimSharedRecognizerAndDoesNotConsumeDownload(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/search/movie":
			_, _ = writer.Write([]byte(`{"results":[{"id":346,"title":"七武士","original_title":"Seven Samurai","original_language":"ja","release_date":"1954-04-26","popularity":80}]}`))
		case "/movie/346":
			_, _ = writer.Write([]byte(`{"id":346,"title":"七武士","original_title":"Seven Samurai","original_language":"ja","release_date":"1954-04-26","poster_path":"/seven.jpg","genres":[{"id":18,"name":"剧情"}],"production_countries":[{"iso_3166_1":"JP"}]}`))
		default:
			http.NotFound(writer, request)
		}
	}))
	defer upstream.Close()

	service, adapter, actor, store, _, downloaders := siteFixture(t)
	metadata := NewMetadataSettingsService(service.db, service.audit, store, tmdb.Credential{Kind: tmdb.CredentialKindReadAccessToken, Value: "test-token"})
	metadata.clientFactory = func(tmdb.Credential, string, string) (*tmdb.Client, error) {
		return tmdb.NewForTest("test-token", upstream.URL, upstream.Client())
	}
	service.SetMetadataSettings(metadata)
	adapter.searchTitle = "Seven.Samurai.1954.2160p.UHD.BluRay.REMUX.HDR10.DoVi.x265.DTS-HD.MA.[GROUP]"
	created, err := service.Create(context.Background(), actor, validSiteInput("PTTime", "https://one.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Seven Samurai", SiteID: &created.ID, Page: 1})
	if err != nil || len(groups) != 1 || len(groups[0].Items) != 1 {
		t.Fatalf("groups=%+v err=%v", groups, err)
	}
	token := groups[0].Items[0].Token
	result, err := service.RecognizeResult(context.Background(), actor, token)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != mediaRecognitionStatusMatched || result.Title != "七武士" || result.OriginalTitle != "Seven Samurai" || result.MediaType != "movie" || result.Year == nil || *result.Year != 1954 || result.TMDBID == nil || *result.TMDBID != 346 {
		t.Fatalf("recognition=%+v", result)
	}
	if !strings.HasPrefix(result.PosterURL, "/api/v1/discovery/images/tmdb/") || result.Specifications.Resolution != "2160p" || result.Specifications.Source != "UHD BluRay REMUX" || result.Specifications.VideoCodec != "H.265/HEVC" || result.Specifications.AudioCodec != "DTS-HD MA" || result.Specifications.HDR != "HDR10 / Dolby Vision" || result.Specifications.ReleaseGroup != "GROUP" {
		t.Fatalf("recognition presentation=%+v", result)
	}
	if adapter.downloads != 0 {
		t.Fatalf("recognition fetched torrent %d time(s)", adapter.downloads)
	}
	if _, err := service.resolveClaim(token, actor.User.ID); err != nil {
		t.Fatalf("recognition consumed claim: %v", err)
	}
	denied := actor
	denied.ResourceRules = []AuthorizationRule{{PermissionCode: authz.PermissionDiscoveryRead, Effect: models.AuthorizationEffectDeny, ResourceType: models.AuthorizationResourceSite, ResourceID: uintID(created.ID)}}
	if _, err := service.RecognizeResult(context.Background(), denied, token); ErrorCode(err) != CodePermissionDenied {
		t.Fatalf("resource-denied recognition error=%v", err)
	}
	claim, err := service.resolveClaim(token, actor.User.ID)
	if err != nil || claim.ManualTMDBID == nil || *claim.ManualTMDBID != 346 || claim.ManualMediaType != "movie" || claim.RecognitionManual || claim.RecognitionSource != mediaIdentitySourceAutomatic || claim.RecognitionStatus != mediaIdentityStatusVerified || claim.RecognitionLocked {
		t.Fatalf("automatic verified identity was not bound to claim: claim=%+v err=%v", claim, err)
	}
	service.SetMetadataSettings(nil)
	fallback, err := service.RecognizeResult(context.Background(), actor, token)
	if err != nil || fallback.Status != mediaRecognitionStatusUnrecognized || fallback.ErrorCode != mediaRecognitionCredentialMissing || fallback.Title != "Seven Samurai" || fallback.Year == nil || *fallback.Year != 1954 || fallback.PosterURL != "" || fallback.Specifications.Resolution != "2160p" || fallback.Specifications.VideoCodec != "H.265/HEVC" {
		t.Fatalf("metadata-free fallback=%+v err=%v", fallback, err)
	}
	foreign := actor
	foreign.User.ID++
	if _, err := service.RecognizeResult(context.Background(), foreign, token); ErrorCode(err) != CodeSiteResultExpired {
		t.Fatalf("foreign recognition error=%v", err)
	}
	downloader, err := downloaders.Create(actor, DownloaderInput{Name: "Automatic PT qBit", Type: models.DownloaderTypeQBittorrent, BaseURL: "http://qbit.example.test", Enabled: true}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	download, err := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: token, DownloaderID: downloader.ID}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	var task models.DownloadTask
	if err := service.db.First(&task, "id = ?", download.ID).Error; err != nil {
		t.Fatal(err)
	}
	if task.IdentitySource != mediaIdentitySourceAutomatic || task.IdentityStatus != mediaIdentityStatusVerified || task.IdentityLocked || task.IdentityRevision != 1 || task.RecognitionOverrideTMDBID != nil || !strings.Contains(task.IdentitySnapshotJSON, `"tmdb_id":346`) {
		t.Fatalf("automatic identity was promoted to a manual override: %+v", task)
	}
}

func TestMediaIdentitySearchAggregatesAliasesDeduplicatesAndBindsVerifiedIdentity(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/movie/346" {
			http.NotFound(writer, request)
			return
		}
		_, _ = writer.Write([]byte(`{"id":346,"title":"七武士","original_title":"Seven Samurai","original_language":"ja","release_date":"1954-04-26","alternative_titles":{"titles":[{"iso_3166_1":"TW","title":"七武士"},{"iso_3166_1":"US","title":"Seven Samurai"}]},"translations":{"translations":[{"iso_639_1":"en","iso_3166_1":"US","data":{"title":"Seven Samurai"}}]}}`))
	}))
	defer upstream.Close()

	service, adapter, actor, store, _, _ := siteFixture(t)
	var businessLog bytes.Buffer
	service.log = zerolog.New(zerolog.SyncWriter(&businessLog)).With().Timestamp().Logger()
	metadata := NewMetadataSettingsService(service.db, service.audit, store, tmdb.Credential{Kind: tmdb.CredentialKindReadAccessToken, Value: "test-token"})
	metadata.clientFactory = func(tmdb.Credential, string, string) (*tmdb.Client, error) {
		return tmdb.NewForTest("test-token", upstream.URL, upstream.Client())
	}
	service.SetMetadataSettings(metadata)
	adapter.searchTitle = "Seven.Samurai.1954.1080p.BluRay.x265-GROUP"
	adapter.searchErrByKeyword = map[string]error{"七武士": errors.New("localized search unavailable")}
	created, err := service.Create(context.Background(), actor, validSiteInput("PTTime", "https://identity.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	var streamedMetadata MediaIdentitySearchResult
	streamedGroups := []SiteSearchGroup{}
	callbackOrder := []string{}
	if err := service.SearchMediaIdentityEach(context.Background(), actor, MediaIdentitySearchInput{MediaType: "movie", TMDBID: 346, SiteID: &created.ID, Page: 1}, func(metadata MediaIdentitySearchResult) {
		streamedMetadata = metadata
		callbackOrder = append(callbackOrder, "media")
	}, func(group SiteSearchGroup) {
		streamedGroups = append(streamedGroups, group)
		callbackOrder = append(callbackOrder, "site")
	}); err != nil {
		t.Fatal(err)
	}
	if len(callbackOrder) != 2 || callbackOrder[0] != "media" || callbackOrder[1] != "site" || streamedMetadata.TMDBID != 346 || len(streamedGroups) != 1 || streamedGroups[0].Items == nil || len(streamedGroups[0].Items) != 1 {
		t.Fatalf("stream metadata=%+v groups=%+v order=%v", streamedMetadata, streamedGroups, callbackOrder)
	}
	result, err := service.SearchMediaIdentity(context.Background(), actor, MediaIdentitySearchInput{MediaType: "movie", TMDBID: 346, SiteID: &created.ID, Page: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.Title != "七武士" || len(result.QueryNames) != 2 || len(result.Groups) != 1 || len(result.Groups[0].Items) != 1 || result.Groups[0].Items[0].MatchedName == "" || result.Groups[0].ErrorCount != 1 {
		t.Fatalf("result=%+v", result)
	}
	if streamedMetadata.QueryNames[0] != result.QueryNames[0] || streamedGroups[0].Items[0].Title != result.Groups[0].Items[0].Title || streamedGroups[0].Items[0].MatchedName != result.Groups[0].Items[0].MatchedName {
		t.Fatalf("JSON/SSE service projections diverged: stream=%+v json=%+v", streamedGroups, result.Groups)
	}
	claim, err := service.resolveClaim(result.Groups[0].Items[0].Token, actor.User.ID)
	if err != nil || claim.ManualTMDBID == nil || *claim.ManualTMDBID != 346 || claim.ManualMediaType != "movie" || claim.RecognitionSource != mediaIdentitySourceDirectID || claim.RecognitionStatus != mediaIdentityStatusVerified || claim.RecognitionLocked {
		t.Fatalf("claim=%+v err=%v", claim, err)
	}
	encoded, _ := json.Marshal(result)
	queries := businessRecords(t, &businessLog, "event_code", "site.query.start")
	if len(queries) != len(adapter.searchBases) || len(queries) != 4 {
		t.Fatalf("logs added or hid provider requests: logged=%d actual=%d", len(queries), len(adapter.searchBases))
	}
	terminals := businessRecords(t, &businessLog, "event_code", "site.search.finish")
	if len(terminals) != 2 || terminals[0]["outcome"] != "partial" || terminals[1]["outcome"] != "partial" || terminals[1]["identity_kept"] != float64(1) || terminals[1]["failed_count"] != float64(1) {
		t.Fatalf("partial site execution was lost: %+v", terminals)
	}
	for _, forbidden := range []string{"localized search unavailable", "passkey-server-only", "server-only-secret", "https://identity.example.test", "test-token"} {
		if strings.Contains(businessLog.String(), forbidden) {
			t.Fatalf("search narrative leaked private provider fact: %q", forbidden)
		}
	}
	if strings.Contains(string(encoded), "error_count") {
		t.Fatalf("internal partial failure count leaked through public JSON: %s", encoded)
	}
	for _, forbidden := range []string{"passkey-server-only", "token=server-only-secret", "https://identity.example.test", `"torrent_id"`} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("identity search leaked %q: %s", forbidden, encoded)
		}
	}
}

func TestBindExpectedIdentityFreezesMatchingClaimAndRejectsMismatchBeforeDownload(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/movie/346" {
			http.NotFound(writer, request)
			return
		}
		_, _ = writer.Write([]byte(`{"id":346,"title":"七武士","original_title":"Seven Samurai","original_language":"ja","release_date":"1954-04-26","alternative_titles":{"titles":[{"iso_3166_1":"US","title":"Seven Samurai"}]},"translations":{"translations":[]}}`))
	}))
	defer upstream.Close()

	service, adapter, actor, store, _, _ := siteFixture(t)
	metadata := NewMetadataSettingsService(service.db, service.audit, store, tmdb.Credential{Kind: tmdb.CredentialKindReadAccessToken, Value: "test-token"})
	metadata.clientFactory = func(tmdb.Credential, string, string) (*tmdb.Client, error) {
		return tmdb.NewForTest("test-token", upstream.URL, upstream.Client())
	}
	service.SetMetadataSettings(metadata)
	created, err := service.Create(context.Background(), actor, validSiteInput("Expected identity", "https://expected-identity.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}

	adapter.searchTitle = "Seven.Samurai.1954.1080p.BluRay.x265-GROUP"
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Seven Samurai", SiteID: &created.ID, Page: 1})
	if err != nil || len(groups) != 1 || len(groups[0].Items) != 1 {
		t.Fatalf("matching groups=%+v err=%v", groups, err)
	}
	matchingToken := groups[0].Items[0].Token
	if err := service.BindExpectedIdentity(context.Background(), actor, matchingToken, "movie", 346); err != nil {
		t.Fatal(err)
	}
	claim, err := service.resolveClaim(matchingToken, actor.User.ID)
	if err != nil || claim.ManualTMDBID == nil || *claim.ManualTMDBID != 346 || claim.ManualMediaType != "movie" || claim.RecognitionSource != mediaIdentitySourceDirectID || claim.RecognitionStatus != mediaIdentityStatusVerified {
		t.Fatalf("bound claim=%+v err=%v", claim, err)
	}
	if err := service.bindClaimRecognition(matchingToken, actor.User.ID, 347, "movie", mediaIdentitySourceDirectID, mediaIdentityStatusVerified, false); err != nil {
		t.Fatal(err)
	}
	if err := service.BindExpectedIdentity(context.Background(), actor, matchingToken, "movie", 346); ErrorCode(err) != CodeSiteResultIdentityMismatch {
		t.Fatalf("release title replaced a conflicting verified claim: %v", err)
	}
	claim, err = service.resolveClaim(matchingToken, actor.User.ID)
	if err != nil || claim.ManualTMDBID == nil || *claim.ManualTMDBID != 347 {
		t.Fatal("conflicting verified claim changed", err)
	}

	adapter.searchTitle = "Completely.Unrelated.Movie.1954.1080p.WEB-DL"
	adapter.searchSubtitle = "Seven Samurai"
	groups, err = service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Unrelated", SiteID: &created.ID, Page: 1})
	if err != nil || len(groups) != 1 || len(groups[0].Items) != 1 {
		t.Fatalf("mismatch groups=%+v err=%v", groups, err)
	}
	mismatchToken := groups[0].Items[0].Token
	if err := service.BindExpectedIdentity(context.Background(), actor, mismatchToken, "movie", 346); ErrorCode(err) != CodeSiteResultIdentityMismatch {
		t.Fatalf("mismatch error=%v", err)
	}
	if adapter.downloads != 0 {
		t.Fatalf("identity validation fetched torrent %d time(s)", adapter.downloads)
	}
	claim, err = service.resolveClaim(mismatchToken, actor.User.ID)
	if err != nil || claim.ManualTMDBID != nil || claim.InFlight {
		t.Fatalf("mismatch claim was mutated: claim=%+v err=%v", claim, err)
	}
}

func TestMediaIdentityResultMatchesMultilingualReleaseTitle(t *testing.T) {
	names := []tmdb.SearchName{
		{Value: "迪迦奥特曼", Locale: "zh-CN", Kind: "localized"},
		{Value: "Ultraman Tiga", Locale: "en", Kind: "english"},
		{Value: "ウルトラマンティガ", Locale: "ja", Kind: "original"},
	}
	title := "[DBD-Raws][迪迦奥特曼/Ultraman Tiga/ウルトラマンティガ][01-52TV全集+剧场+OV+特典][1080P][BDRip][HEVC-10bit][FLAC][MKV]"
	if !mediaIdentityResultMatches(title, names, "tv", nil, nil) {
		t.Fatalf("multilingual release title was filtered: %q", title)
	}
	if mediaIdentityResultMatches("[DBD-Raws][戴拿奥特曼][01-51][1080P]", names, "tv", nil, nil) {
		t.Fatal("unrelated release title matched the verified identity")
	}
	seasonTwo := 2
	if mediaIdentityResultMatches("Ultraman Tiga 1080p WEB-DL", names, "tv", nil, &seasonTwo) || mediaIdentityResultMatches("Ultraman Tiga S01 1080p WEB-DL", names, "tv", nil, &seasonTwo) {
		t.Fatal("season-scoped identity search accepted a release without the exact season")
	}
	if !mediaIdentityResultMatches("Ultraman Tiga S02 1080p WEB-DL", names, "tv", nil, &seasonTwo) {
		t.Fatal("season-scoped identity search rejected the exact season")
	}
	firstAirYear := 2005
	if !mediaIdentityResultMatches("Ultraman Tiga 2026 S02 1080p WEB-DL", names, "tv", &firstAirYear, &seasonTwo) {
		t.Fatal("TV identity search incorrectly treated first-air year as a release-year gate")
	}
	if mediaIdentityResultMatches("Ultraman Tiga 2026 1080p WEB-DL", names, "movie", &firstAirYear, nil) {
		t.Fatal("movie identity search accepted a conflicting release year")
	}
}

func TestMediaIdentityEvidenceUsesWholeNames(t *testing.T) {
	names := []tmdb.SearchName{{Value: "鬼怪"}, {Value: "Goblin"}}
	season := 1
	for _, tc := range []struct {
		title, subtitle string
		name            string
		matchesTitle    bool
	}{
		{title: "鬼怪.S01E05.1080p.WEB-DL", name: "鬼怪", matchesTitle: true},
		{title: "鬼怪 (粤配) S01E05 1080p", name: "鬼怪", matchesTitle: true},
		{title: "鬼怪 / Goblin S01E05 1080p", name: "鬼怪", matchesTitle: true},
		{title: "鬼怪 Goblin S01E05 1080p", name: "鬼怪", matchesTitle: true},
		{title: "魔鬼怪医 S01E05 1080p"},
		{title: "纯白鬼怪 S01E05 1080p"},
		{title: "鬼怪？纯白 S01E05 1080p"},
		{title: "The Goblin Hunter S01E05 1080p"},
		{title: "Series pack S01E05 1080p", subtitle: "鬼怪 | Goblin", name: "鬼怪"},
		{title: "Series pack S01E05 1080p", subtitle: "影视推荐：纯白鬼怪"},
		{title: "Series pack S02E05 1080p", subtitle: "鬼怪"},
	} {
		t.Run(tc.title+tc.subtitle, func(t *testing.T) {
			name, matchesTitle := mediaIdentityResultEvidence(tc.title, tc.subtitle, names, "tv", nil, &season)
			if name != tc.name || matchesTitle != tc.matchesTitle {
				t.Fatalf("evidence = %q/%t, want %q/%t", name, matchesTitle, tc.name, tc.matchesTitle)
			}
		})
	}
}

func TestMediaIdentityEvidencePreservesOfficialTitleNumbers(t *testing.T) {
	names := []tmdb.SearchName{{Value: "寒战1994"}, {Value: "寒戰1994"}, {Value: "Cold War 1994"}}
	year, season := 2026, 1
	for _, tc := range []struct {
		title, subtitle string
		name            string
		matchesTitle    bool
	}{
		{title: "寒战1994", name: "寒战1994", matchesTitle: true},
		{title: "寒战1994.2160p.WEB-DL.H265", name: "寒战1994", matchesTitle: true},
		{title: "寒战1994 (2026)", name: "寒战1994", matchesTitle: true},
		{title: "寒战1994.2026.2160p.WEB-DL.H265", name: "寒战1994", matchesTitle: true},
		{title: "寒戰1994.2026.1080p", name: "寒戰1994", matchesTitle: true},
		{title: "Cold.War.1994.2160p.WEB-DL", name: "Cold War 1994", matchesTitle: true},
		{title: "寒战1994 / Cold War 1994 (2026)", name: "寒战1994", matchesTitle: true},
		{title: "寒战1994 Cold War 1994 2160p WEB-DL", name: "寒战1994", matchesTitle: true},
		{title: "寒战１９９４.2026.2160p", name: "寒战1994", matchesTitle: true},
		{title: "寒战1994 (2025)", name: "寒战1994", matchesTitle: true},
		{title: "寒战1994 (2012)"},
		{title: "寒战 (1994)"},
		{title: "寒战[1994].2160p"},
		{title: "寒战1994.2012.2160p.WEB-DL.H265"},
		{title: "2012 寒战1994 2160p"},
		{title: "寒战1994 / Cold War 1994 (2012)"},
		{title: "寒战1994续集"},
		{title: "寒战19940.2160p"},
		{title: "新寒战1994.2160p"},
		{title: "前传 寒战1994.2160p"},
		{title: "寒战1994 续集.2160p"},
		{title: "The Cold War 1994 Story.2160p"},
		{title: "片名数字甲占位 寒战1994.2160p"},
		{title: "ohmycinenumericatitle Cold War 1994.2160p"},
		{title: "Movie pack", subtitle: "寒战1994 / Cold War 1994", name: "寒战1994"},
	} {
		t.Run(tc.title+tc.subtitle, func(t *testing.T) {
			name, matchesTitle := mediaIdentityResultEvidence(tc.title, tc.subtitle, names, "movie", &year, nil)
			if name != tc.name || matchesTitle != tc.matchesTitle {
				t.Fatalf("evidence = %q/%t, want %q/%t", name, matchesTitle, tc.name, tc.matchesTitle)
			}
		})
	}
	for _, tc := range []struct {
		name, title string
		year        int
		matches     bool
	}{
		{"1917", "1917.1080p.BluRay", 2019, true},
		{"1917", "1917 (2019)", 2019, true},
		{"1917", "1917 (2012)", 2019, false},
		{"1917", "其他 1917.1080p", 2019, false},
		{"1984", "1984", 1984, true},
		{"1984", "1984.1984.1080p", 1984, true},
		{"1984", "1984 (1984)", 2026, false},
		{"1984", "1984 (2012)", 1984, false},
		{"1984", "19840.1080p", 1984, false},
	} {
		t.Run(tc.title, func(t *testing.T) {
			if got := mediaIdentityResultMatches(tc.title, []tmdb.SearchName{{Value: tc.name}}, "movie", &tc.year, nil); got != tc.matches {
				t.Fatalf("matches = %t, want %t", got, tc.matches)
			}
		})
	}
	if mediaIdentityResultMatches("寒战1994 / Cold War 1994 (1984)", append(names, tmdb.SearchName{Value: "1984"}), "movie", &year, nil) {
		t.Fatal("an independent release year was protected as another numeric alias")
	}
	for _, title := range []string{"寒战1994.S01E05.1080p", "寒战1994.S02E05.1080p", "寒战1994.1080p"} {
		want := strings.Contains(title, "S01E05")
		if got := mediaIdentityResultMatches(title, names, "tv", &year, &season); got != want {
			t.Fatalf("season-scoped %q = %t, want %t", title, got, want)
		}
	}
}

func TestSiteResultRecognitionReturnsStructuredEpisodeFactsWithoutInventingSpecialEpisodes(t *testing.T) {
	service, adapter, actor, _, _, _ := siteFixture(t)
	created, err := service.Create(context.Background(), actor, validSiteInput("Episode facts", "https://episodes.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	lookup := func(title string) SiteRecognitionSummary {
		adapter.searchTitle = title
		groups, searchErr := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Ultraman", SiteID: &created.ID, Page: 1})
		if searchErr != nil || len(groups) != 1 || len(groups[0].Items) != 1 {
			t.Fatalf("groups=%+v err=%v", groups, searchErr)
		}
		result, recognizeErr := service.RecognizeResult(context.Background(), actor, groups[0].Items[0].Token)
		if recognizeErr != nil {
			t.Fatal(recognizeErr)
		}
		return result
	}

	complete := lookup("[DBD-Raws][迪迦奥特曼/Ultraman Tiga/ウルトラマンティガ][01-52TV全集+剧场+OV+特典][1080P][BDRip][HEVC-10bit][简体字幕外挂][FLAC][MKV]")
	if complete.EngineVersion != mediarecognition.EngineVersion || complete.MediaType != "tv" || complete.Episodes == nil || complete.Episodes.EpisodeMin == nil || *complete.Episodes.EpisodeMin != 1 || complete.Episodes.EpisodeMax == nil || *complete.Episodes.EpisodeMax != 52 || complete.Episodes.Count != 52 {
		t.Fatalf("complete=%+v", complete)
	}
	payload, err := json.Marshal(complete)
	if err != nil || !strings.Contains(string(payload), `"engine_version":"`+mediarecognition.EngineVersion+`"`) || !strings.Contains(string(payload), `"episode_min":1`) || !strings.Contains(string(payload), `"episode_max":52`) {
		t.Fatalf("payload=%s err=%v", payload, err)
	}

	season := lookup("Ai qing gong yu 2012 S03 2160p WEB-DL H.265 AAC-ZmWeb")
	if season.Episodes == nil || season.Episodes.Season == nil || *season.Episodes.Season != 3 || season.Episodes.SeasonYear == nil || *season.Episodes.SeasonYear != 2012 || season.Episodes.EpisodeMin != nil {
		t.Fatalf("season=%+v", season)
	}

	special := lookup("Ultraman Tiga Gaiden Revival of the Ancient Giant WEB-DL 2160P HEVC AAC-Side")
	if special.Episodes != nil {
		t.Fatalf("special feature was disguised as an ordinary episode: %+v", special)
	}
}

func TestSiteResultRecognitionUsesBoundedSubtitleAndSearchTypeAsWeakContext(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		query := request.URL.Query().Get("query")
		switch request.URL.Path {
		case "/search/movie":
			if query != "Ultraman Tiga The Final Odyssey" {
				_, _ = writer.Write([]byte(`{"results":[]}`))
				return
			}
			_, _ = writer.Write([]byte(`{"results":[{"id":58443,"title":"迪迦奥特曼：最终圣战","original_title":"Ultraman Tiga: The Final Odyssey","original_language":"ja","release_date":"2000-03-11","popularity":30}]}`))
		case "/search/tv":
			_, _ = writer.Write([]byte(`{"results":[]}`))
		case "/movie/58443":
			_, _ = writer.Write([]byte(`{"id":58443,"title":"迪迦奥特曼：最终圣战","original_title":"Ultraman Tiga: The Final Odyssey","original_language":"ja","release_date":"2000-03-11","genres":[{"id":878,"name":"科幻"}],"production_countries":[{"iso_3166_1":"JP"}]}`))
		default:
			http.NotFound(writer, request)
		}
	}))
	defer upstream.Close()

	service, adapter, actor, store, _, _ := siteFixture(t)
	metadata := NewMetadataSettingsService(service.db, service.audit, store, tmdb.Credential{Kind: tmdb.CredentialKindReadAccessToken, Value: "test-token"})
	metadata.clientFactory = func(tmdb.Credential, string, string) (*tmdb.Client, error) {
		return tmdb.NewForTest("test-token", upstream.URL, upstream.Client())
	}
	service.SetMetadataSettings(metadata)
	adapter.searchTitle = "Final.Odyssey.1080p.WEB-DL.H264.AAC-Side"
	adapter.searchSubtitle = "Ultraman Tiga The Final Odyssey"
	created, err := service.Create(context.Background(), actor, validSiteInput("Context", "https://context.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Final Odyssey", MediaType: "movie", SiteID: &created.ID, Page: 1})
	if err != nil || len(groups) != 1 || len(groups[0].Items) != 1 {
		t.Fatalf("groups=%+v err=%v", groups, err)
	}
	claim, err := service.resolveClaim(groups[0].Items[0].Token, actor.User.ID)
	if err != nil || claim.Subtitle != adapter.searchSubtitle || claim.MediaTypeHint != "movie" {
		t.Fatalf("claim=%+v err=%v", claim, err)
	}
	result, err := service.RecognizeResult(context.Background(), actor, groups[0].Items[0].Token)
	if err != nil || result.Status != mediaRecognitionStatusMatched || result.TMDBID == nil || *result.TMDBID != 58443 || result.MediaType != "movie" {
		t.Fatalf("recognition=%+v err=%v", result, err)
	}

	if got := safeRecognitionClaimSubtitle("https://example.invalid/private"); got != "" {
		t.Fatalf("URL-like subtitle entered recognition context: %q", got)
	}
	if got := safeRecognitionClaimSubtitle("C:/private/media/title.mkv"); got != "" {
		t.Fatalf("path-like subtitle entered recognition context: %q", got)
	}
	if got := safeRecognitionClaimSubtitle("Title token=private"); got != "" {
		t.Fatalf("credential-like subtitle entered recognition context: %q", got)
	}
	if got := safeRecognitionClaimSubtitle("Title [tmdbid=58443]"); got != "" {
		t.Fatalf("untrusted direct hint entered recognition context: %q", got)
	}
	if got := safeRecognitionMediaTypeHint("anime"); got != "" {
		t.Fatalf("unsupported media type entered recognition context: %q", got)
	}
}

func TestSiteManualRecognitionSearchesSafeCandidatesAndBindsVerifiedIdentityToDownload(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/search/movie":
			if request.URL.Query().Get("query") != "The Final Odyssey" {
				t.Fatalf("query=%q", request.URL.Query().Get("query"))
			}
			_, _ = writer.Write([]byte(`{"results":[{"id":58443,"title":"迪迦奥特曼：最终圣战","original_title":"Ultraman Tiga: The Final Odyssey","original_language":"ja","release_date":"2000-03-11","poster_path":"/final.jpg","popularity":30}]}`))
		case "/movie/58443":
			_, _ = writer.Write([]byte(`{"id":58443,"title":"迪迦奥特曼：最终圣战","original_title":"Ultraman Tiga: The Final Odyssey","original_language":"ja","release_date":"2000-03-11","poster_path":"/final.jpg","genres":[{"id":878,"name":"科幻"}],"production_countries":[{"iso_3166_1":"JP"}]}`))
		default:
			http.NotFound(writer, request)
		}
	}))
	defer upstream.Close()

	service, adapter, actor, store, _, downloaders := siteFixture(t)
	metadata := NewMetadataSettingsService(service.db, service.audit, store, tmdb.Credential{Kind: tmdb.CredentialKindReadAccessToken, Value: "test-token"})
	metadata.clientFactory = func(tmdb.Credential, string, string) (*tmdb.Client, error) {
		return tmdb.NewForTest("test-token", upstream.URL, upstream.Client())
	}
	service.SetMetadataSettings(metadata)
	adapter.searchTitle = "The Final Odyssey 1080p WEB-DL H264 AAC-Side"
	created, err := service.Create(context.Background(), actor, validSiteInput("PTTime", "https://one.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "The Final Odyssey", SiteID: &created.ID, Page: 1})
	if err != nil || len(groups) != 1 || len(groups[0].Items) != 1 {
		t.Fatalf("groups=%+v err=%v", groups, err)
	}
	token := groups[0].Items[0].Token
	foreign := actor
	foreign.User.ID++
	if _, err := service.RecognitionCandidates(context.Background(), foreign, token, "The Final Odyssey", "movie", nil); ErrorCode(err) != CodeSiteResultExpired {
		t.Fatalf("foreign candidate search err=%v", err)
	}
	candidates, err := service.RecognitionCandidates(context.Background(), actor, token, "The Final Odyssey", "movie", nil)
	if err != nil || len(candidates) != 1 || candidates[0].ID != 58443 || !strings.HasPrefix(candidates[0].PosterURL, "/api/v1/discovery/images/tmdb/") {
		t.Fatalf("candidates=%+v err=%v", candidates, err)
	}
	verified, err := service.OverrideResultRecognition(context.Background(), actor, SiteManualRecognitionInput{ResultToken: token, TMDBID: 58443, MediaType: "movie"})
	if err != nil || verified.Status != mediaRecognitionStatusMatched || !verified.ManualOverride || verified.TMDBID == nil || *verified.TMDBID != 58443 || verified.Title != "迪迦奥特曼：最终圣战" {
		t.Fatalf("verified=%+v err=%v", verified, err)
	}
	// A late automatic result must not overwrite the verified manual choice.
	if err := service.bindClaimRecognition(token, actor.User.ID, 999, "tv", "tmdb", mediaIdentityStatusVerified, false); err != nil {
		t.Fatal(err)
	}
	claim, err := service.resolveClaim(token, actor.User.ID)
	if err != nil || claim.ManualTMDBID == nil || *claim.ManualTMDBID != 58443 || claim.ManualMediaType != "movie" || claim.TorrentID != "42" {
		t.Fatalf("claim=%+v err=%v", claim, err)
	}

	downloader, err := downloaders.Create(actor, DownloaderInput{Name: "Manual PT qBit", Type: models.DownloaderTypeQBittorrent, BaseURL: "http://qbit.example.test", Enabled: true}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: token, DownloaderID: downloader.ID}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	var task models.DownloadTask
	if err := service.db.First(&task, "id = ?", result.ID).Error; err != nil {
		t.Fatal(err)
	}
	if task.RecognitionOverrideTMDBID == nil || *task.RecognitionOverrideTMDBID != 58443 || task.RecognitionOverrideMediaType != "movie" {
		t.Fatalf("manual identity did not cross the claim/download boundary: %+v", task)
	}
	encoded, _ := json.Marshal(candidates)
	for _, forbidden := range []string{"torrent_id", "provider", "passkey", "final.jpg"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("candidate response leaked %q: %s", forbidden, encoded)
		}
	}
}

func TestSiteRecognitionRejectsReservedClaimBeforeMetadataLookup(t *testing.T) {
	service, _, actor, _, _, _ := siteFixture(t)
	token, err := service.issueClaim(siteResultClaim{
		ActorID:   actor.User.ID,
		SiteID:    1,
		TorrentID: "private-torrent-id",
		Title:     "Reserved Result",
		ExpiresAt: service.now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.reserveClaim(token, actor.User.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := service.RecognizeResult(context.Background(), actor, token); ErrorCode(err) != CodeSiteResultExpired {
		t.Fatalf("quick recognition accepted an in-flight claim: %v", err)
	}
	if _, err := service.RecognitionCandidates(context.Background(), actor, token, "Reserved Result", "movie", nil); ErrorCode(err) != CodeSiteResultExpired {
		t.Fatalf("candidate search accepted an in-flight claim: %v", err)
	}
	if _, err := service.OverrideResultRecognition(context.Background(), actor, SiteManualRecognitionInput{ResultToken: token, TMDBID: 1, MediaType: "movie"}); ErrorCode(err) != CodeSiteResultExpired {
		t.Fatalf("manual override accepted an in-flight claim: %v", err)
	}
}

func TestSiteDownloadUsesExistingDownloadPipelineAndConsumesToken(t *testing.T) {
	service, adapter, actor, _, _, downloaders := siteFixture(t)
	created, err := service.Create(context.Background(), actor, validSiteInput("PTTime", "https://one.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Seven Samurai", SiteID: &created.ID, Page: 1})
	if err != nil || len(groups) != 1 || len(groups[0].Items) != 1 {
		t.Fatalf("groups=%+v err=%v", groups, err)
	}
	downloader, err := downloaders.Create(actor, DownloaderInput{Name: "PT qBit", Type: models.DownloaderTypeQBittorrent, BaseURL: "http://qbit.example.test", Enabled: true}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	token := groups[0].Items[0].Token
	adapter.downloadErr = sitepkg.ErrUnavailable
	if _, err := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: token, DownloaderID: downloader.ID, Priority: 10}, RequestContext{}); ErrorCode(err) != CodeSiteUnavailable {
		t.Fatalf("failed provider call err=%v", err)
	}
	adapter.downloadErr = nil
	result, err := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: token, DownloaderID: downloader.ID, Priority: 10}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	var task models.DownloadTask
	if err := service.db.First(&task, "id = ?", result.ID).Error; err != nil {
		t.Fatal(err)
	}
	plaintext, err := service.downloads.credentials.Decrypt(downloadSourcePurpose(task.ID), task.SourceCiphertext)
	if err != nil {
		t.Fatal(err)
	}
	var source downloadSourceEnvelope
	if err := json.Unmarshal([]byte(plaintext), &source); err != nil {
		t.Fatal(err)
	}
	if source.Kind != downloadpkg.SourceTorrent || task.JobID == "" || strings.Contains(task.SourceCiphertext, "passkey-server-only") {
		t.Fatalf("download did not enter normal pipeline: %+v", task)
	}
	if adapter.downloads != 1 {
		t.Fatalf("downloads=%d", adapter.downloads)
	}
	if _, err := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: token, DownloaderID: downloader.ID}, RequestContext{}); ErrorCode(err) != CodeSiteResultExpired {
		t.Fatalf("reused token err=%v", err)
	}
}

func TestBTResolverUsesExistingDownloadPipelineWithoutPublicSourceLeak(t *testing.T) {
	service, _, actor, _, _, downloaders := siteFixture(t)
	const magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"
	adapter := &stubResolverAdapter{stubSiteAdapter: &stubSiteAdapter{kind: "nyaa", testErr: map[string]error{}, searchErr: map[string]error{}}, resolved: sitepkg.Source{Magnet: magnet}}
	service.adapters["nyaa"] = adapter
	created, err := service.Create(context.Background(), actor, SiteInput{Name: "Nyaa", Kind: "nyaa", BaseURL: "https://nyaa.si", Enabled: true, Priority: 100, TimeoutSeconds: 12, RateLimitPerMinute: 120}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Seven Samurai", SiteID: &created.ID, Page: 1})
	if err != nil || len(groups) != 1 || len(groups[0].Items) != 1 || groups[0].SiteType != "bt" {
		t.Fatalf("groups=%+v err=%v", groups, err)
	}
	public, _ := json.Marshal(groups)
	if strings.Contains(string(public), "magnet:") || strings.Contains(string(public), "0123456789abcdef") {
		t.Fatal("BT source leaked into search DTO")
	}
	downloader, err := downloaders.Create(actor, DownloaderInput{Name: "BT qBit", Type: models.DownloaderTypeQBittorrent, BaseURL: "http://qbit.example.test", Enabled: true}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: groups[0].Items[0].Token, DownloaderID: downloader.ID, Priority: 10}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	var task models.DownloadTask
	if err := service.db.First(&task, "id = ?", result.ID).Error; err != nil {
		t.Fatal(err)
	}
	raw, err := service.downloads.credentials.Decrypt(downloadSourcePurpose(task.ID), task.SourceCiphertext)
	if err != nil {
		t.Fatal(err)
	}
	var source downloadSourceEnvelope
	if json.Unmarshal([]byte(raw), &source) != nil || source.Kind != downloadpkg.SourceURL || source.URL != magnet {
		t.Fatalf("unexpected encrypted source: %+v", source)
	}
	groups, err = service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Seven Samurai", SiteID: &created.ID, Page: 1})
	if err != nil || len(groups) != 1 || len(groups[0].Items) != 1 {
		t.Fatalf("second search groups=%+v err=%v", groups, err)
	}
	adapter.resolved = sitepkg.Source{Magnet: magnet, Torrent: []byte("d4:infod4:name7:samuraiee"), Filename: "both.torrent"}
	if _, err := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: groups[0].Items[0].Token, DownloaderID: downloader.ID}, RequestContext{}); ErrorCode(err) != CodeSiteResponseInvalid {
		t.Fatalf("ambiguous resolver source err=%v", err)
	}
}

func TestPluginResourceDownloadLoadsBridgeIdentityAndPersistsSourceSnapshot(t *testing.T) {
	service, _, actor, _, _, downloaders := siteFixture(t)
	const (
		connectionID = "11111111-1111-4111-8111-111111111111"
		claimID      = "22222222-2222-4222-8222-222222222222"
		resourceID   = "fixture-resource"
		magnet       = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"
	)
	bridge := &stubPluginResourceBridge{pluginID: "org.ohmycine.fixture", version: "1.2.3", magnet: magnet}
	service.SetPluginResourceBridge(bridge)
	now := service.now()
	packageRecord := models.PluginPackage{PluginID: bridge.pluginID, Version: bridge.version, RepositoryOwner: "fixture", RepositoryRepo: "plugins", RegistryCommit: strings.Repeat("a", 40), RegistryEntryJSON: `{}`, ManifestURL: "https://example.test/manifest.json", PackageURL: "https://example.test/plugin.omcp", PackageSHA256: strings.Repeat("b", 64), ExtractedTreeSHA256: strings.Repeat("c", 64), ManifestJSON: `{}`, PackagePath: t.TempDir(), VerifiedAt: now, CreatedAt: now}
	if err := service.db.Create(&packageRecord).Error; err != nil {
		t.Fatal(err)
	}
	installation := models.PluginInstallation{PluginID: bridge.pluginID, ActivePackageID: packageRecord.ID, Status: models.PluginInstallationEnabled, Revision: 1, InstalledAt: now, UpdatedAt: now}
	if err := service.db.Create(&installation).Error; err != nil {
		t.Fatal(err)
	}
	connection := models.PluginConnection{ID: connectionID, PluginID: bridge.pluginID, Name: "Fixture resource connection", ConfigJSON: `{}`, CredentialMode: models.PluginCredentialModeCookie, ResourceType: "bt_resource", EntryOrigin: "https://resource.example.test", Enabled: true, Revision: 1, CreatedAt: now, UpdatedAt: now}
	if err := service.db.Create(&connection).Error; err != nil {
		t.Fatal(err)
	}
	site := models.Site{Name: "Fixture resource site", NameNormalized: "fixture-resource-site", Kind: pluginResourceKind, SourceType: "plugin", PluginID: bridge.pluginID, PluginConnectionID: connectionID, BaseURL: "https://resource.example.test", Enabled: true, Priority: 100, TimeoutSeconds: 12, RateLimitPerMinute: 120, CreatedAt: now, UpdatedAt: now}
	if err := service.db.Create(&site).Error; err != nil {
		t.Fatal(err)
	}
	token, err := service.issueClaim(siteResultClaim{ActorID: actor.User.ID, SiteID: site.ID, PluginClaimID: claimID, TorrentID: resourceID, Title: "Fixture.Resource.2026", ExpiresAt: now.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	resourceClaim := models.PluginResourceClaim{ID: claimID, TokenHash: tokenDigest(token), OwnerID: actor.User.ID, SiteID: site.ID, PluginID: bridge.pluginID, PluginVersion: bridge.version, PluginConnectionID: connectionID, ResourceID: resourceID, Title: "Fixture.Resource.2026", ExpiresAt: now.Add(time.Minute), CreatedAt: now}
	if err := service.db.Create(&resourceClaim).Error; err != nil {
		t.Fatal(err)
	}
	downloader, err := downloaders.Create(actor, DownloaderInput{Name: "Plugin BT qBit", Type: models.DownloaderTypeQBittorrent, BaseURL: "http://qbit.example.test", Enabled: true}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: token, DownloaderID: downloader.ID, Priority: 10}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	if bridge.connectionID != connectionID || bridge.resourceID != resourceID {
		t.Fatalf("plugin bridge received connection=%q resource=%q", bridge.connectionID, bridge.resourceID)
	}
	var task models.DownloadTask
	if err := service.db.First(&task, "id = ?", result.ID).Error; err != nil {
		t.Fatal(err)
	}
	if task.PluginID != bridge.pluginID || task.PluginVersion != bridge.version || task.PluginConnectionID != connectionID || task.PluginResourceClaimID != claimID {
		t.Fatalf("plugin source snapshot was not preserved: %+v", task)
	}
	plaintext, err := service.downloads.credentials.Decrypt(downloadSourcePurpose(task.ID), task.SourceCiphertext)
	if err != nil {
		t.Fatal(err)
	}
	var source downloadSourceEnvelope
	if err := json.Unmarshal([]byte(plaintext), &source); err != nil || source.Kind != downloadpkg.SourceURL || source.URL != magnet {
		t.Fatalf("unexpected encrypted source=%+v err=%v", source, err)
	}
	if err := service.db.First(&resourceClaim, "id = ?", claimID).Error; err != nil || resourceClaim.ConsumedAt == nil {
		t.Fatalf("resource claim was not consumed atomically: %+v err=%v", resourceClaim, err)
	}
}

func TestPublicBTTorrentBridgeUsesTrustedSiteProvenance(t *testing.T) {
	torrent := []byte("d4:infod4:name4:testee")
	wantMagnet, err := downloadpkg.TorrentMagnet(torrent)
	if err != nil {
		t.Fatal(err)
	}
	mikan, found := builtin.DefinitionForKey("mikan")
	if !found {
		t.Fatal("Mikan definition missing")
	}
	source, err := siteTorrentDownloadSource(mikan, true, models.DownloaderTypePan115Offline, torrent, "mikan.torrent")
	if err != nil || source.Kind != downloadpkg.SourceURL || source.URL != wantMagnet || len(source.Torrent) != 0 {
		t.Fatalf("Mikan bridge source=%+v err=%v", source, err)
	}

	pt, _ := builtin.DefinitionForKey("pttime")
	if _, err := siteTorrentDownloadSource(pt, true, models.DownloaderTypePan115Offline, torrent, "private.torrent"); ErrorCode(err) != CodeDownloadSourceInvalid {
		t.Fatalf("private PT torrent bridge err=%v", err)
	}
	torznab, _ := builtin.DefinitionForKey("torznab")
	torznabSource, err := siteTorrentDownloadSource(torznab, true, models.DownloaderTypePan115Offline, torrent, "mixed.torrent")
	if err != nil || torznabSource.Kind != downloadpkg.SourceURL || torznabSource.URL != wantMagnet {
		t.Fatalf("Torznab BT bridge source=%+v err=%v", torznabSource, err)
	}
	qbitSource, err := siteTorrentDownloadSource(pt, true, models.DownloaderTypeQBittorrent, torrent, "private.torrent")
	if err != nil || qbitSource.Kind != downloadpkg.SourceTorrent || string(qbitSource.Torrent) != string(torrent) {
		t.Fatalf("qBittorrent source=%+v err=%v", qbitSource, err)
	}
}

func TestSiteDownloadClaimAllowsOnlyOneConcurrentConsumer(t *testing.T) {
	service, adapter, actor, _, _, downloaders := siteFixture(t)
	created, err := service.Create(context.Background(), actor, validSiteInput("PTTime", "https://one.example.test"), RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	groups, err := service.Search(context.Background(), actor, SiteSearchInput{Keyword: "Seven Samurai", SiteID: &created.ID, Page: 1})
	if err != nil || len(groups) != 1 || len(groups[0].Items) != 1 {
		t.Fatalf("groups=%+v err=%v", groups, err)
	}
	downloader, err := downloaders.Create(actor, DownloaderInput{Name: "Concurrent PT qBit", Type: models.DownloaderTypeQBittorrent, BaseURL: "http://qbit.example.test", Enabled: true}, RequestContext{})
	if err != nil {
		t.Fatal(err)
	}
	adapter.downloadStarted = make(chan struct{}, 1)
	adapter.downloadRelease = make(chan struct{})
	token := groups[0].Items[0].Token
	firstDone := make(chan error, 1)
	go func() {
		_, downloadErr := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: token, DownloaderID: downloader.ID}, RequestContext{})
		firstDone <- downloadErr
	}()
	select {
	case <-adapter.downloadStarted:
	case <-time.After(time.Second):
		t.Fatal("first consumer did not reserve claim")
	}
	if _, err := service.Download(context.Background(), actor, SiteDownloadInput{ResultToken: token, DownloaderID: downloader.ID}, RequestContext{}); ErrorCode(err) != CodeSiteResultExpired {
		t.Fatalf("concurrent consumer err=%v", err)
	}
	close(adapter.downloadRelease)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("first consumer did not finish")
	}
	if adapter.downloads != 1 {
		t.Fatalf("provider download calls=%d", adapter.downloads)
	}
}
