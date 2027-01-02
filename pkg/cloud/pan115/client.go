package pan115

import (
	"bytes"
	"context"
	"encoding/base32"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	pan115sdk "github.com/SheltonZhu/115driver/pkg/driver"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/cloud"
	"golang.org/x/time/rate"
)

const (
	defaultTimeout      = 15 * time.Second
	defaultPageSize     = int64(200)
	maxPageSize         = int64(pan115sdk.MaxDirPageLimit)
	bulkTreePageSize    = int64(pan115sdk.MaxDirPageLimit)
	bulkFolderPageSize  = int64(5000)
	bulkRequestSpacing  = 500 * time.Millisecond
	maxInFlightCalls    = 34
	maxBackgroundCalls  = 32
	maxOfflineTaskPages = int64(50)
	bulkFoldersEndpoint = "https://proapi.115.com/app/2.0/chrome/downfolders"
	// The 115 direct-link endpoint rejects the SDK's legacy 115Browser UA for
	// some accounts, although ordinary metadata APIs still accept it. Use a
	// current browser UA only when issuing and consuming an expiring file URL;
	// it is intentionally separate from the SDK client's API UA.
	downloadBrowserUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

var errCircuitOpen = errors.New("115 request circuit is cooling down")

type sdkClient interface {
	CookieCheck() error
	GetUser() (*pan115sdk.UserInfo, error)
	GetInfo() (pan115sdk.InfoData, error)
	ListPage(string, int64, int64, ...pan115sdk.ListOption) (*[]pan115sdk.File, error)
	GetFile(string) (*pan115sdk.File, error)
	DownloadWithUA(string, string) (*pan115sdk.DownloadInfo, error)
	AddOfflineTaskURIs([]string, string, ...pan115sdk.OfflineOption) ([]string, error)
	ListOfflineTask(int64) (pan115sdk.OfflineTaskResp, error)
	DeleteOfflineTasks([]string, bool) error
	ListTreeFiles(string, int64, int64) ([]pan115sdk.File, int64, error)
	ListTreeFolders(string, int64, int64) ([]bulkFolder, bool, error)
	ListLifeEvents(int) (lifeEventBatch, error)
}

type recycleSDK interface {
	CleanRecycleBin(string, ...string) error
	ListRecycleBin(int, int) ([]pan115sdk.RecycleBinItem, error)
}

type shareSDK interface {
	GetShareSnapWithUA(string, string, string, string, ...pan115sdk.Query) (*pan115sdk.ShareSnapResp, error)
	ReceiveShare(string, string, []string, string) error
}

type mutationSDK interface {
	Mkdir(string, string) (string, error)
	Move(string, ...string) error
	Copy(string, ...string) error
	Rename(string, string) error
	Delete(...string) error
}

type uploadSDK interface {
	UploadFastOrByMultipart(string, string, int64, *os.File, ...pan115sdk.UploadMultipartOption) error
}

type directoryPathSDK interface {
	DirName2CID(string) (*pan115sdk.APIGetDirIDResp, error)
}

type sdkAdapter struct {
	*pan115sdk.Pan115Client
	nativeUIDMu sync.Mutex
}

var _ directoryPathSDK = (*sdkAdapter)(nil)

const shareReceiveEndpoint = "https://webapi.115.com/share/receive"

type shareReceiveResponse struct {
	pan115sdk.BasicResp
}

func (s *sdkAdapter) ReceiveShare(shareCode, receiveCode string, fileIDs []string, directoryID string) error {
	result := shareReceiveResponse{}
	response, err := s.Client.R().SetFormData(map[string]string{
		"share_code": shareCode, "receive_code": receiveCode,
		"file_id": strings.Join(fileIDs, ","), "cid": directoryID, "is_check": "0",
	}).SetHeader("referer", pan115sdk.BuildShareReferer(shareCode, receiveCode)).
		SetHeader("User-Agent", pan115sdk.UA115Browser).
		SetResult(&result).ForceContentType("application/json;charset=UTF-8").Post(shareReceiveEndpoint)
	if err != nil {
		return err
	}
	if response.IsError() {
		return fmt.Errorf("115 share receive returned HTTP %d", response.StatusCode())
	}
	return result.Err()
}

type bulkFolder struct {
	ID       string
	ParentID string
	Name     string
}

type bulkFolderResponse struct {
	pan115sdk.BasicResp
	Data struct {
		List        []bulkFolderWire `json:"list"`
		HasNextPage flexibleBool     `json:"has_next_page"`
	} `json:"data"`
}

type bulkFolderWire struct {
	ID       pan115sdk.IntString `json:"fid"`
	ParentID pan115sdk.IntString `json:"pid"`
	Name     string              `json:"fn"`
}

type flexibleBool bool

func (value *flexibleBool) UnmarshalJSON(data []byte) error {
	var boolean bool
	if err := json.Unmarshal(data, &boolean); err == nil {
		*value = flexibleBool(boolean)
		return nil
	}
	var number int
	if err := json.Unmarshal(data, &number); err == nil {
		*value = number != 0
		return nil
	}
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return err
	}
	*value = flexibleBool(text == "1" || strings.EqualFold(text, "true"))
	return nil
}

func (s *sdkAdapter) ListTreeFiles(directoryID string, offset, limit int64) ([]pan115sdk.File, int64, error) {
	result := pan115sdk.FileListResp{}
	response, err := s.Client.R().SetQueryParams(map[string]string{
		"aid": "1", "cid": directoryID, "offset": strconv.FormatInt(offset, 10), "limit": strconv.FormatInt(limit, 10),
		"show_dir": "0", "count_folders": "0", "cur": "0", "type": "99", "fc_mix": "0", "format": "json",
	}).SetResult(&result).ForceContentType("application/json;charset=UTF-8").Get(pan115sdk.ApiFileList)
	if err != nil {
		return nil, 0, err
	}
	if response.IsError() {
		return nil, 0, fmt.Errorf("115 bulk file request returned HTTP %d", response.StatusCode())
	}
	if !result.State {
		return nil, 0, errors.New("115 bulk file request was rejected")
	}
	files := make([]pan115sdk.File, 0, len(result.Files))
	for index := range result.Files {
		files = append(files, *(&pan115sdk.File{}).From(&result.Files[index]))
	}
	return files, int64(result.Count), nil
}

func (s *sdkAdapter) ListTreeFolders(pickCode string, page, limit int64) ([]bulkFolder, bool, error) {
	result := bulkFolderResponse{}
	response, err := s.Client.R().SetQueryParams(map[string]string{
		"pickcode": pickCode, "page": strconv.FormatInt(page, 10), "per_page": strconv.FormatInt(limit, 10),
	}).SetResult(&result).ForceContentType("application/json;charset=UTF-8").Get(bulkFoldersEndpoint)
	if err != nil {
		return nil, false, err
	}
	if response.IsError() {
		return nil, false, fmt.Errorf("115 bulk folder request returned HTTP %d", response.StatusCode())
	}
	if !result.State {
		return nil, false, errors.New("115 bulk folder request was rejected")
	}
	folders := make([]bulkFolder, 0, len(result.Data.List))
	for _, item := range result.Data.List {
		folders = append(folders, bulkFolder{ID: string(item.ID), ParentID: string(item.ParentID), Name: strings.TrimSpace(item.Name)})
	}
	return folders, bool(result.Data.HasNextPage), nil
}

type Client struct {
	selective       *selectiveOfflineState
	sdk             sdkClient
	downloadHTTP    *http.Client
	listRate        *rate.Limiter
	interactiveRate *rate.Limiter
	pipelineRate    *rate.Limiter
	bulkRate        *rate.Limiter
	directRate      *rate.Limiter
	offlineRate     *rate.Limiter
	eventRate       *rate.Limiter
	mkdirRate       *rate.Limiter
	uploadRate      *rate.Limiter
	moveRate        *rate.Limiter
	copyRate        *rate.Limiter
	renameRate      *rate.Limiter
	recycleRate     *rate.Limiter
	purgeRate       *rate.Limiter
	offlinePages    sync.Map
	callSlots       chan struct{}
	backgroundRead  chan struct{}
	stateMu         sync.Mutex
	now             func() time.Time
	jitter          func() time.Duration
	riskFails       int
	transientFails  int
	backoffTil      time.Time
	circuitTil      time.Time
	recyclePassword string
	beforeCall      func(context.Context) error
	onCallResult    func(error)
	authExpired     bool
}

func New(config cloud.Config) (cloud.Driver, error) {
	parsed, err := ParseCookie(config.Cookie)
	if err != nil {
		return nil, cloud.Error(cloud.CodeCookieInvalid, false, err)
	}
	resourceAccount, err := credentialResourceAccount(parsed)
	if err != nil {
		return nil, cloud.Error(cloud.CodeCookieInvalid, false, err)
	}
	credential := &pan115sdk.Credential{UID: parsed.UID, CID: parsed.CID, SEID: parsed.SEID, KID: parsed.KID}
	httpClient := &http.Client{
		Timeout:       defaultTimeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}
	// The Cookie-authenticated offline endpoint returns a non-JSON "decode
	// fail" response for generic and iOS user agents. 115Browser is required
	// for offline submission and remains compatible with the read APIs.
	sdk := pan115sdk.New(pan115sdk.WithClient(httpClient), pan115sdk.UA(pan115sdk.UA115Browser)).ImportCredential(credential)
	// Wrap the SDK-created transport, preserving its DNS/proxy/TLS and pooling
	// configuration. Diagnostics never substitute another HTTP route.
	httpClient.Transport = offlineDiagnosticTransport{base: httpClient.Transport}
	return &Client{
		selective:  &selectiveOfflineState{store: config.Operations, account: resourceAccount},
		beforeCall: config.BeforeCall, onCallResult: config.OnCallResult,
		sdk: &sdkAdapter{Pan115Client: sdk}, downloadHTTP: newDownloadHTTPClient(), listRate: rate.NewLimiter(rate.Every(2*time.Second), 1),
		interactiveRate: rate.NewLimiter(rate.Every(250*time.Millisecond), 1), pipelineRate: rate.NewLimiter(rate.Every(250*time.Millisecond), 1),
		bulkRate: rate.NewLimiter(rate.Every(bulkRequestSpacing), 1), directRate: rate.NewLimiter(rate.Every(time.Second), 1),
		offlineRate: rate.NewLimiter(rate.Every(2*time.Second), 1), eventRate: rate.NewLimiter(rate.Every(5*time.Second), 1),
		// Healthy mutations are concurrency bounded by callSlots, not paced at a
		// permanently slow rate. waitForRecovery/recordOutcome are shared by the
		// whole account and introduce backoff/circuit breaking only after an
		// actual 405/429/risk response; successful probes restore full capacity.
		mkdirRate: rate.NewLimiter(rate.Inf, 1), uploadRate: rate.NewLimiter(rate.Inf, 1),
		moveRate: rate.NewLimiter(rate.Inf, 1), copyRate: rate.NewLimiter(rate.Inf, 1), renameRate: rate.NewLimiter(rate.Inf, 1),
		recycleRate: rate.NewLimiter(rate.Inf, 1), purgeRate: rate.NewLimiter(rate.Inf, 1),
		// Background scans may use up to 32 calls while two global slots remain
		// available for interactive/playback work.
		callSlots: make(chan struct{}, maxInFlightCalls), backgroundRead: make(chan struct{}, maxBackgroundCalls), now: time.Now, jitter: defaultJitter, recyclePassword: strings.TrimSpace(config.RecyclePassword),
	}, nil
}

// offlineWireFailure retains only finite response facts. SDK CheckErr otherwise
// drops HTTP status and includes the complete (potentially secret) body in its
// error. Its typed cause still controls definite-rejection/retry semantics.
type offlineWireFailure struct {
	operation, responseKind   string
	httpStatus, providerErrno int
	risk, transient           bool
	cause                     error
}

func (e *offlineWireFailure) Error() string { return "115 offline request failed" }
func (e *offlineWireFailure) Unwrap() error { return e.cause }
func (e *offlineWireFailure) Timeout() bool {
	var timeout interface{ Timeout() bool }
	return errors.As(e.cause, &timeout) && timeout.Timeout()
}
func (e *offlineWireFailure) ProviderFailureDetails() (string, int, int, string) {
	return e.operation, e.httpStatus, e.providerErrno, e.responseKind
}

type offlineDiagnosticTransport struct{ base http.RoundTripper }

func (t offlineDiagnosticTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.base.RoundTrip(request)
	operation := ordinaryWireOperation(request)
	if err != nil || operation == "" {
		return response, err
	}
	failure := &offlineWireFailure{operation: operation, httpStatus: response.StatusCode}
	fail := func(kind string, cause error) (*http.Response, error) {
		response.Body.Close()
		failure.responseKind, failure.cause = kind, cause
		return nil, failure
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		cause := error(pan115sdk.ErrUnexpected)
		if response.StatusCode == 405 || response.StatusCode == 429 {
			failure.risk = true
			cause = cloud.Error(cloud.CodeRateLimited, true, cause)
		}
		failure.transient = response.StatusCode == 502 || response.StatusCode == 503 || response.StatusCode == 504
		return fail("http_error", cause)
	}
	const limit = 2 << 20
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		failure.transient = isTransientResponse(err)
		return fail("read_error", err)
	}
	if len(raw) > limit {
		return fail("response_too_large", pan115sdk.ErrUnexpected)
	}
	var envelope pan115sdk.BasicResp
	if json.Unmarshal(raw, &envelope) != nil {
		return fail("invalid_response", pan115sdk.ErrUnexpected)
	}
	if !envelope.State {
		failure.providerErrno = int(envelope.Errno)
		if failure.providerErrno == 0 {
			failure.providerErrno = envelope.ErrNo
		}
		// Preserve the existing account-recovery classification before dropping
		// the SDK's body-bearing error. Only these private booleans survive;
		// neither the raw response nor its message becomes an error cause.
		observed := pan115sdk.GetErr(failure.providerErrno, string(raw))
		failure.risk, failure.transient = isRiskResponse(observed), isTransientResponse(observed)
		// Share metadata can remain readable after expiration. This receive
		// rejection is permanent, but only an explicit boolean failure and the
		// exact business code prove it; a lost/malformed response does not.
		if operation == "share_receive" && expiredShareReceiveResponse(raw) {
			return fail("provider_error", cloud.Error(cloud.CodeShareExpired, false, nil))
		}
		return fail("provider_error", pan115sdk.GetErr(failure.providerErrno))
	}
	response.Body.Close()
	response.Body = io.NopCloser(bytes.NewReader(raw))
	return response, nil
}

func ordinaryWireOperation(request *http.Request) string {
	if request.Method != http.MethodPost || request.URL.Scheme != "https" {
		return ""
	}
	if request.URL.Host == "webapi.115.com" && request.URL.Path == "/share/receive" {
		return "share_receive"
	}
	if request.URL.Host != "lixian.115.com" {
		return ""
	}
	q := request.URL.Query()
	if request.URL.Path == "/lixianssp/" && q.Get("ac") == "add_task_urls" {
		return "submit"
	}
	if request.URL.Path == "/lixian/" && q.Get("ct") == "lixian" {
		switch q.Get("ac") {
		case "task_lists":
			return "reconcile"
		case "task_del":
			return "cancel"
		}
	}
	return ""
}

func (c *Client) Provider() string { return cloud.ProviderPan115 }

func (c *Client) Capabilities() cloud.Capabilities {
	return cloud.Capabilities{NetworkDrive: true, DirectoryList: true, Watch: true, NativeOfflineDownload: true, ShareReceive: true, TemporaryDirectURL: true, SignedProxy: true, FileUpload: true, ChangeCursor: true, CreateDirectory: true, Move: true, Copy: true, Rename: true, Recycle: true}
}

const (
	maxShareTopLevelItems = 1000
	// The official share page defines ShareState.Expired = 7. The outer
	// response state only indicates that the metadata request succeeded.
	shareStateExpired = 7
)

var shareCodePattern = regexp.MustCompile(`^[A-Za-z0-9_-]{4,128}$`)
var shareItemIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func parseShareLink(raw string) (string, string, error) {
	raw = strings.TrimSpace(raw)
	if len(raw) == 0 || len(raw) > 4096 || strings.ContainsAny(raw, "\x00\r\n") {
		return "", "", cloud.Error(cloud.CodeShareInvalid, false, errors.New("share link is invalid"))
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "https" {
		return "", "", cloud.Error(cloud.CodeShareInvalid, false, errors.New("share link is invalid"))
	}
	host := strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
	if host != "115.com" && !strings.HasSuffix(host, ".115.com") && host != "115cdn.com" && !strings.HasSuffix(host, ".115cdn.com") {
		return "", "", cloud.Error(cloud.CodeShareInvalid, false, errors.New("share host is invalid"))
	}
	segments := strings.Split(strings.Trim(parsed.EscapedPath(), "/"), "/")
	if len(segments) != 2 || segments[0] != "s" {
		return "", "", cloud.Error(cloud.CodeShareInvalid, false, errors.New("share path is invalid"))
	}
	shareCode, unescapeErr := url.PathUnescape(segments[1])
	if unescapeErr != nil || !shareCodePattern.MatchString(shareCode) {
		return "", "", cloud.Error(cloud.CodeShareInvalid, false, errors.New("share code is invalid"))
	}
	query := parsed.Query()
	receiveCode := strings.TrimSpace(query.Get("password"))
	if receiveCode == "" {
		receiveCode = strings.TrimSpace(query.Get("pwd"))
	}
	if receiveCode == "" {
		receiveCode = strings.TrimSpace(query.Get("receive_code"))
	}
	if len(receiveCode) < 1 || len(receiveCode) > 32 || strings.ContainsAny(receiveCode, "\x00\r\n&=#") {
		return "", "", cloud.Error(cloud.CodeShareInvalid, false, errors.New("share receive code is invalid"))
	}
	return shareCode, receiveCode, nil
}

func validShareItemName(name string) bool {
	return name != "" && name != "." && name != ".." && len([]rune(name)) <= 255 && !strings.ContainsAny(name, "\x00\r\n/\\")
}

func (c *Client) InspectShare(ctx context.Context, raw string) (cloud.ShareSnapshot, error) {
	return c.InspectShareDirectory(ctx, raw, "0")
}

func (c *Client) InspectShareDirectory(ctx context.Context, raw, directoryID string) (cloud.ShareSnapshot, error) {
	if !shareItemIDPattern.MatchString(directoryID) {
		return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeShareInvalid, false, errors.New("invalid share directory"))
	}
	shareCode, receiveCode, err := parseShareLink(raw)
	if err != nil {
		return cloud.ShareSnapshot{}, err
	}
	sdk, ok := c.sdk.(shareSDK)
	if !ok {
		return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeUnavailable, false, errors.New("115 share API is unavailable"))
	}
	result := cloud.ShareSnapshot{ShareCode: shareCode, ReceiveCode: receiveCode}
	seenItemIDs := make(map[string]struct{}, maxShareTopLevelItems)
	pageLimit := int(maxPageSize)
	if pageLimit > maxShareTopLevelItems {
		pageLimit = maxShareTopLevelItems
	}
	complete := false
	for offset := 0; offset < maxShareTopLevelItems; {
		var page *pan115sdk.ShareSnapResp
		callErr := c.waitAndCall(ctx, c.offlineRate, func() error {
			var sdkErr error
			page, sdkErr = sdk.GetShareSnapWithUA(downloadBrowserUserAgent, shareCode, receiveCode, directoryID, pan115sdk.QueryLimit(pageLimit), pan115sdk.QueryOffset(offset))
			return sdkErr
		})
		if callErr != nil {
			return cloud.ShareSnapshot{}, mapError(callErr)
		}
		if page == nil {
			return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 returned no share snapshot"))
		}
		if page.Data.ShareState == shareStateExpired || page.Data.Shareinfo.ShareState == shareStateExpired {
			return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeShareExpired, false, nil)
		}
		if page.Data.Count > maxShareTopLevelItems {
			return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeShareTooLarge, false, errors.New("share contains too many top-level items"))
		}
		if result.Title == "" {
			result.Title = strings.TrimSpace(page.Data.Shareinfo.ShareTitle)
		}
		for _, item := range page.Data.List {
			id, name := strings.TrimSpace(item.FileID), strings.TrimSpace(item.FileName)
			if item.IsFile == 0 {
				id = strings.TrimSpace(string(item.CategoryID))
			}
			if item.IsFile != 0 && item.IsFile != 1 {
				return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeResponseInvalid, false, nil)
			}
			if !shareItemIDPattern.MatchString(id) || !validShareItemName(name) || int64(item.Size) < 0 {
				return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 returned an invalid share item"))
			}
			if _, exists := seenItemIDs[id]; exists {
				return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 returned a duplicate share item"))
			}
			seenItemIDs[id] = struct{}{}
			result.Items = append(result.Items, cloud.ShareItem{ID: id, Name: name, IsDir: item.IsFile == 0, Size: int64(item.Size)})
			if len(result.Items) > maxShareTopLevelItems {
				return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeShareTooLarge, false, errors.New("share contains too many top-level items"))
			}
		}
		pageItems := len(page.Data.List)

		if page.Data.Count < 0 || (page.Data.Count > 0 && len(result.Items) > page.Data.Count) {
			return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeResponseInvalid, false, nil)
		}
		if page.Data.Count > 0 {
			if len(result.Items) == page.Data.Count {
				complete = true
				break
			}
			if pageItems == 0 {
				return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeResponseInvalid, false, nil)
			}
		} else if pageItems < pageLimit {
			complete = true
			break
		}

		offset += pageItems
	}
	if !complete {
		return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeShareTooLarge, false, nil)
	}
	if len(result.Items) == 0 && directoryID == "0" {
		return cloud.ShareSnapshot{}, cloud.Error(cloud.CodeShareEmpty, false, errors.New("share is empty"))
	}
	return result, nil
}

func (c *Client) ReceiveShare(ctx context.Context, snapshot cloud.ShareSnapshot, directoryID string) error {
	directoryID = normalizeID(directoryID)
	if !shareCodePattern.MatchString(snapshot.ShareCode) || snapshot.ReceiveCode == "" || !shareItemIDPattern.MatchString(directoryID) || len(snapshot.Items) == 0 || len(snapshot.Items) > maxShareTopLevelItems {
		return cloud.Error(cloud.CodeShareInvalid, false, errors.New("share snapshot is invalid"))
	}
	ids := make([]string, 0, len(snapshot.Items))
	seen := make(map[string]struct{}, len(snapshot.Items))
	for _, item := range snapshot.Items {
		id := strings.TrimSpace(item.ID)
		if !shareItemIDPattern.MatchString(id) {
			return cloud.Error(cloud.CodeShareInvalid, false, errors.New("share item identity is invalid"))
		}
		if _, exists := seen[id]; exists {
			return cloud.Error(cloud.CodeShareInvalid, false, errors.New("share item identity is duplicated"))
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	sdk, ok := c.sdk.(shareSDK)
	if !ok {
		return cloud.Error(cloud.CodeUnavailable, false, errors.New("115 share API is unavailable"))
	}
	if err := c.waitAndCallOwned(ctx, c.offlineRate, func() error {
		return sdk.ReceiveShare(snapshot.ShareCode, snapshot.ReceiveCode, ids, directoryID)
	}); err != nil {
		return mapError(err)
	}
	return nil
}

func (c *Client) CreateDirectory(ctx context.Context, parentID, name string) (cloud.Item, error) {
	parentID = normalizeID(parentID)
	name, err := mutationName(name)
	if err != nil {
		return cloud.Item{}, err
	}
	sdk, ok := c.sdk.(mutationSDK)
	if !ok {
		return cloud.Item{}, cloud.Error(cloud.CodeUnavailable, false, errors.New("115 mutation API is unavailable"))
	}
	var itemID string
	if err := c.waitAndCallOwned(ctx, c.mkdirRate, func() error {
		var callErr error
		itemID, callErr = sdk.Mkdir(parentID, name)
		return callErr
	}); err != nil {
		return cloud.Item{}, mapError(err)
	}
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return cloud.Item{}, cloud.Error(cloud.CodeMutationUnknown, true, errors.New("115 returned no created directory identity"))
	}
	return cloud.Item{ID: itemID, ParentID: parentID, Name: name, IsDir: true}, nil
}

func (c *Client) Upload(ctx context.Context, request cloud.UploadRequest) (cloud.Item, error) {
	parentID := normalizeID(request.ParentID)
	name, err := mutationName(request.Name)
	if err != nil || request.Size <= 0 {
		return cloud.Item{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 upload request is invalid"))
	}
	file, ok := request.Reader.(*os.File)
	if !ok || file == nil {
		return cloud.Item{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 upload requires a managed regular file"))
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != request.Size {
		return cloud.Item{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 upload file changed"))
	}
	sdk, ok := c.sdk.(uploadSDK)
	if !ok {
		return cloud.Item{}, cloud.Error(cloud.CodeUnavailable, false, errors.New("115 upload API is unavailable"))
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return cloud.Item{}, cloud.Error(cloud.CodeResponseInvalid, false, err)
	}
	if err := c.guardCredential(ctx); err != nil {
		return cloud.Item{}, err
	}
	if err := c.waitForRecovery(ctx); err != nil {
		return cloud.Item{}, mapError(err)
	}
	if err := c.uploadRate.Wait(ctx); err != nil {
		return cloud.Item{}, mapError(err)
	}
	select {
	case c.callSlots <- struct{}{}:
	case <-ctx.Done():
		return cloud.Item{}, mapError(ctx.Err())
	}
	if err := c.guardCredential(ctx); err != nil {
		<-c.callSlots
		return cloud.Item{}, err
	}
	request.ParentID, request.Name = parentID, name
	var uploadErr error
	if observed, ok := c.sdk.(observedUploadSDK); ok {
		uploadErr = observed.UploadObserved(ctx, request, file)
	} else {
		uploadErr = sdk.UploadFastOrByMultipart(parentID, name, request.Size, file, pan115sdk.UploadMultipartWithThreadsNum(1))
	}
	<-c.callSlots
	c.recordOutcome(uploadErr)
	if c.onCallResult != nil {
		c.onCallResult(mapError(uploadErr))
	}
	if uploadErr != nil {
		mapped := mapError(uploadErr)
		code, _ := cloud.ErrorInfo(mapped)
		if code != cloud.CodeAuthExpired && code != cloud.CodeCookieInvalid && code != cloud.CodeRateLimited {
			return cloud.Item{}, cloud.Error(cloud.CodeMutationUnknown, true, errors.New("115 upload outcome requires reconciliation"))
		}
		return cloud.Item{}, mapped
	}
	if err := ctx.Err(); err != nil {
		return cloud.Item{}, cloud.Error(cloud.CodeMutationUnknown, true, errors.New("115 upload outcome requires reconciliation"))
	}
	matches := make([]cloud.Item, 0, 1)
	for offset := int64(0); offset < 10_000; offset += maxPageSize {
		page, err := c.List(ctx, parentID, cloud.PageRequest{Offset: offset, Limit: maxPageSize})
		if err != nil {
			return cloud.Item{}, cloud.Error(cloud.CodeMutationUnknown, true, errors.New("115 upload outcome requires reconciliation"))
		}
		for _, item := range page.Items {
			if item.Name == name && !item.IsDir && item.Size == request.Size {
				matches = append(matches, item)
			}
		}
		if !page.HasMore {
			break
		}
	}
	if len(matches) != 1 {
		return cloud.Item{}, cloud.Error(cloud.CodeMutationUnknown, true, errors.New("115 upload result could not be reconciled"))
	}
	return matches[0], nil
}

func (c *Client) Move(ctx context.Context, itemID, targetParentID string) error {
	return c.MoveMany(ctx, []string{itemID}, targetParentID)
}

func (c *Client) Copy(ctx context.Context, itemID, targetParentID string) error {
	return c.CopyMany(ctx, []string{itemID}, targetParentID)
}

func (c *Client) MoveMany(ctx context.Context, itemIDs []string, targetParentID string) error {
	return c.mutateMany(ctx, c.moveRate, itemIDs, targetParentID, func(sdk mutationSDK, items []string, parent string) error {
		return sdk.Move(parent, items...)
	})
}

func (c *Client) CopyMany(ctx context.Context, itemIDs []string, targetParentID string) error {
	return c.mutateMany(ctx, c.copyRate, itemIDs, targetParentID, func(sdk mutationSDK, items []string, parent string) error {
		return sdk.Copy(parent, items...)
	})
}

func (c *Client) Rename(ctx context.Context, itemID, name string) error {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 item identity is empty"))
	}
	name, err := mutationName(name)
	if err != nil {
		return err
	}
	sdk, ok := c.sdk.(mutationSDK)
	if !ok {
		return cloud.Error(cloud.CodeUnavailable, false, errors.New("115 mutation API is unavailable"))
	}
	if err := c.waitAndCall(ctx, c.renameRate, func() error { return sdk.Rename(itemID, name) }); err != nil {
		return mapError(err)
	}
	return nil
}

func (c *Client) Recycle(ctx context.Context, itemID string) error {
	return c.RecycleMany(ctx, []string{itemID})
}

func (c *Client) RecycleMany(ctx context.Context, itemIDs []string) error {
	items, err := mutationIDs(itemIDs)
	if err != nil {
		return err
	}
	sdk, ok := c.sdk.(mutationSDK)
	if !ok {
		return cloud.Error(cloud.CodeUnavailable, false, errors.New("115 mutation API is unavailable"))
	}
	if err := c.waitAndCallOwned(ctx, c.recycleRate, func() error { return sdk.Delete(items...) }); err != nil {
		return mapError(err)
	}
	return nil
}

func (c *Client) PurgeRecycle(ctx context.Context, itemID string) error {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" || strings.ContainsAny(itemID, "\x00\r\n/, ") {
		return cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 recycle item identity is invalid"))
	}
	sdk, ok := c.sdk.(recycleSDK)
	if !ok {
		return cloud.Error(cloud.CodeUnavailable, false, errors.New("115 recycle cleanup API is unavailable"))
	}
	if err := c.waitAndCall(ctx, c.purgeRate, func() error {
		return sdk.CleanRecycleBin(c.recyclePassword, itemID)
	}); err != nil {
		original := err
		for offset := 0; offset < 1000; offset += 100 {
			var items []pan115sdk.RecycleBinItem
			if listErr := c.waitAndCall(ctx, c.purgeRate, func() error {
				var callErr error
				items, callErr = sdk.ListRecycleBin(offset, 100)
				return callErr
			}); listErr != nil {
				return mapError(original)
			}
			found := false
			for _, item := range items {
				if strings.TrimSpace(item.FileId) == itemID {
					found = true
					break
				}
			}
			if found {
				return mapError(original)
			}
			if len(items) < 100 {
				return nil
			}
		}
		return mapError(original)
	}
	return nil
}

// ClearRecycleBin permanently removes every item in this 115 account's
// recycle bin. The SDK call intentionally receives no item IDs.
func (c *Client) ClearRecycleBin(ctx context.Context) error {
	if c.recyclePassword == "" {
		return cloud.Error(cloud.CodeUnavailable, false, errors.New("115 recycle cleanup credential is unavailable"))
	}
	sdk, ok := c.sdk.(recycleSDK)
	if !ok {
		return cloud.Error(cloud.CodeUnavailable, false, errors.New("115 recycle cleanup API is unavailable"))
	}
	if err := c.waitAndCall(ctx, c.purgeRate, func() error {
		return sdk.CleanRecycleBin(c.recyclePassword)
	}); err != nil {
		return mapError(err)
	}
	return nil
}

func (c *Client) mutateMany(ctx context.Context, limiter *rate.Limiter, itemIDs []string, targetParentID string, call func(mutationSDK, []string, string) error) error {
	items, err := mutationIDs(itemIDs)
	if err != nil {
		return err
	}
	targetParentID = normalizeID(targetParentID)
	for _, itemID := range items {
		if itemID == targetParentID {
			return cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 mutation identity is invalid"))
		}
	}
	sdk, ok := c.sdk.(mutationSDK)
	if !ok {
		return cloud.Error(cloud.CodeUnavailable, false, errors.New("115 mutation API is unavailable"))
	}
	if err := c.waitAndCall(ctx, limiter, func() error { return call(sdk, items, targetParentID) }); err != nil {
		return mapError(err)
	}
	return nil
}

func mutationIDs(itemIDs []string) ([]string, error) {
	if len(itemIDs) == 0 || len(itemIDs) > cloud.MaxBatchMutationItems {
		return nil, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 mutation identity is invalid"))
	}
	result := make([]string, 0, len(itemIDs))
	seen := make(map[string]struct{}, len(itemIDs))
	for _, raw := range itemIDs {
		itemID := strings.TrimSpace(raw)
		if itemID == "" || itemID != raw || strings.ContainsAny(itemID, "\x00\r\n/, ") {
			return nil, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 mutation identity is invalid"))
		}
		if _, duplicate := seen[itemID]; duplicate {
			return nil, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 mutation identity is duplicated"))
		}
		seen[itemID] = struct{}{}
		result = append(result, itemID)
	}
	return result, nil
}

func mutationName(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" || value == "." || value == ".." || len([]rune(value)) > 255 || strings.ContainsAny(value, "/\\\x00\r\n") {
		return "", cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 item name is invalid"))
	}
	for _, r := range value {
		if r < 32 || r == 127 {
			return "", cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 item name is invalid"))
		}
	}
	return value, nil
}

func (c *Client) SubmitOffline(ctx context.Context, uri, directoryID string) (cloud.OfflineTask, error) {
	uri, directoryID = strings.TrimSpace(uri), normalizeID(directoryID)
	if uri == "" || len(uri) > 8192 || strings.ContainsAny(uri, "\x00\r\n") {
		return cloud.OfflineTask{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("offline URI is invalid"))
	}
	if c.ordinaryStore() != nil {
		hash, err := ordinaryURIHash(uri)
		if err != nil {
			return cloud.OfflineTask{}, err
		}
		if hash != "" {
			return c.submitOrdinaryOffline(ctx, uri, directoryID, hash)
		}
	}
	var hashes []string
	err := c.waitAndCallOwned(ctx, c.offlineRate, func() error {
		var err error
		hashes, err = c.addOfflineURIs(ctx, []string{uri}, directoryID)
		return err
	})
	if err != nil {
		if definiteOfflineRejection(err) {
			recorded, recordErr := cloud.RecordOfflineNonAcceptance(ctx)
			if recordErr != nil {
				return cloud.OfflineTask{}, cloud.Error(cloud.CodeMutationUnknown, true, recordErr)
			}
			if recorded {
				return cloud.OfflineTask{}, cloud.WithDefiniteSubmissionNonAcceptance(mapError(err))
			}
		}
		if recovered, ok := c.recoverSubmittedOffline(ctx, uri); ok {
			return recovered, nil
		}
		return cloud.OfflineTask{}, mapError(err)
	}
	if len(hashes) != 1 || strings.TrimSpace(hashes[0]) == "" {
		if recovered, ok := c.recoverSubmittedOffline(ctx, uri); ok {
			return recovered, nil
		}
		return cloud.OfflineTask{}, cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 returned no offline task identity"))
	}
	taskID := strings.TrimSpace(hashes[0])
	if err := c.checkOrdinaryOwner(ctx, taskID, ""); err != nil {
		return cloud.OfflineTask{}, err
	}
	c.offlinePages.Store(taskID, int64(1))
	return cloud.OfflineTask{DirectoryID: directoryID, ID: taskID, Status: "queued", ProviderStatus: 0}, nil
}

func (c *Client) recoverSubmittedOffline(ctx context.Context, uri string) (cloud.OfflineTask, bool) {
	taskID, ok := offlineInfoHash(uri)
	if !ok {
		return cloud.OfflineTask{}, false
	}
	task, err := c.GetOffline(ctx, taskID)
	return task, err == nil
}

func offlineInfoHash(uri string) (string, bool) {
	parsed, err := url.Parse(strings.TrimSpace(uri))
	if err != nil || !strings.EqualFold(parsed.Scheme, "magnet") {
		return "", false
	}
	var exactTopic string
	for key, values := range parsed.Query() {
		if strings.EqualFold(key, "xt") && len(values) > 0 {
			exactTopic = strings.TrimSpace(values[0])
			break
		}
	}
	const prefix = "urn:btih:"
	if len(exactTopic) <= len(prefix) || !strings.EqualFold(exactTopic[:len(prefix)], prefix) {
		return "", false
	}
	value := strings.TrimSpace(exactTopic[len(prefix):])
	switch len(value) {
	case 40:
		decoded, err := hex.DecodeString(value)
		if err != nil || len(decoded) != 20 {
			return "", false
		}
		return strings.ToLower(value), true
	case 32:
		decoded, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(strings.ToUpper(value))
		if err != nil || len(decoded) != 20 {
			return "", false
		}
		return hex.EncodeToString(decoded), true
	default:
		return "", false
	}
}

func (c *Client) GetOffline(ctx context.Context, taskID string) (cloud.OfflineTask, error) {
	if err := c.checkOrdinaryOwner(ctx, taskID, ""); err != nil {
		return cloud.OfflineTask{}, err
	}
	task, err := c.getOfflineNative(ctx, taskID)
	if err == nil {
		err = c.checkOrdinaryOwner(ctx, task.ID, "")
	}
	if err != nil {
		return cloud.OfflineTask{}, err
	}
	return task, nil
}

func (c *Client) getOfflineNative(ctx context.Context, taskID string) (cloud.OfflineTask, error) {
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return cloud.OfflineTask{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("offline task identity is empty"))
	}
	maxPage, cachedPage := int64(1), int64(0)
	if cached, ok := c.offlinePages.Load(taskID); ok {
		if page, valid := cached.(int64); valid && page > 1 && page <= maxOfflineTaskPages {
			cachedPage = page
			response, err := c.listOfflinePage(ctx, page)
			if err != nil {
				return cloud.OfflineTask{}, err
			}
			if task := findOfflineTask(response.Tasks, taskID); task != nil {
				return mapOfflineTask(task), nil
			}
			maxPage = boundedOfflinePageCount(response.PageCount)
		}
	}
	for page := int64(1); page <= maxPage; page++ {
		if page == cachedPage {
			continue
		}
		response, err := c.listOfflinePage(ctx, page)
		if err != nil {
			return cloud.OfflineTask{}, err
		}
		if task := findOfflineTask(response.Tasks, taskID); task != nil {
			c.offlinePages.Store(taskID, page)
			return mapOfflineTask(task), nil
		}
		if count := boundedOfflinePageCount(response.PageCount); count > maxPage {
			maxPage = count
		}
	}
	c.offlinePages.Delete(taskID)
	return cloud.OfflineTask{}, cloud.Error(cloud.CodeNotFound, false, errors.New("offline task was not found"))
}

func (c *Client) listOfflinePage(ctx context.Context, page int64) (pan115sdk.OfflineTaskResp, error) {
	var response pan115sdk.OfflineTaskResp
	if err := c.waitAndCall(ctx, c.offlineRate, func() error {
		var err error
		response, err = c.sdk.ListOfflineTask(page)
		return err
	}); err != nil {
		return pan115sdk.OfflineTaskResp{}, mapError(err)
	}
	return response, nil
}

func findOfflineTask(tasks []*pan115sdk.OfflineTask, taskID string) *pan115sdk.OfflineTask {
	for _, task := range tasks {
		if task != nil && strings.EqualFold(strings.TrimSpace(task.InfoHash), taskID) {
			return task
		}
	}
	return nil
}

func boundedOfflinePageCount(count int64) int64 {
	if count < 1 {
		return 1
	}
	if count > maxOfflineTaskPages {
		return maxOfflineTaskPages
	}
	return count
}

func (c *Client) CancelOffline(ctx context.Context, taskID string, deleteFiles bool) error {
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return cloud.Error(cloud.CodeResponseInvalid, false, errors.New("offline task identity is empty"))
	}
	if hash, ok := nativeV1Hash(taskID); ok && c.ordinaryStore() != nil {
		return c.cancelOrdinaryOffline(ctx, hash, deleteFiles)
	}
	if err := c.waitAndCall(ctx, c.offlineRate, func() error { return c.sdk.DeleteOfflineTasks([]string{taskID}, deleteFiles) }); err != nil {
		return mapError(err)
	}
	c.offlinePages.Delete(taskID)
	return nil
}

func mapOfflineTask(task *pan115sdk.OfflineTask) cloud.OfflineTask {
	progress := task.Percent
	if progress > 1 {
		progress /= 100
	}
	if progress < 0 {
		progress = 0
	}
	if progress > 1 {
		progress = 1
	}
	total, eta := task.Size, task.LeftTime
	status, completed, failed := "queued", false, false
	switch task.Status {
	case 1:
		status = "downloading"
	case 2:
		status, completed = "completed", true
	case -1:
		status, failed = "failed", true
	}
	outputID := strings.TrimSpace(task.DelFileId)
	if outputID == "" {
		outputID = strings.TrimSpace(task.FileId)
	}
	var added *time.Time
	if task.AddTime > 0 {
		value := time.Unix(task.AddTime, 0).UTC()
		added = &value
	}
	return cloud.OfflineTask{DirectoryID: strings.TrimSpace(task.DirId), StartedAt: added, StartProvenance: "provider_added", ID: strings.TrimSpace(task.InfoHash), Name: strings.TrimSpace(task.Name), Status: status, Progress: &progress, BytesTotal: &total, ETASeconds: &eta, OutputItemID: outputID, Completed: completed, Failed: failed, ProviderStatus: task.Status}
}

func (c *Client) Probe(ctx context.Context) (cloud.Account, error) {
	if err := c.waitAndCall(ctx, c.listRate, func() error { return c.sdk.CookieCheck() }); err != nil {
		return cloud.Account{}, mapError(err)
	}
	var user *pan115sdk.UserInfo
	if err := c.waitAndCall(ctx, c.listRate, func() error {
		var err error
		user, err = c.sdk.GetUser()
		return err
	}); err != nil {
		return cloud.Account{}, mapError(err)
	}
	var info pan115sdk.InfoData
	if err := c.waitAndCall(ctx, c.listRate, func() error {
		var err error
		info, err = c.sdk.GetInfo()
		return err
	}); err != nil {
		return cloud.Account{}, mapError(err)
	}
	if _, err := c.List(ctx, "0", cloud.PageRequest{Limit: 1}); err != nil {
		return cloud.Account{}, err
	}
	used, total := uint64(max(info.SpaceInfo.AllUse.Size, 0)), uint64(max(info.SpaceInfo.AllTotal.Size, 0))
	return cloud.Account{ID: strconv.FormatInt(user.UserID, 10), Name: strings.TrimSpace(user.UserName), VIP: user.Vip != 0, UsedBytes: &used, TotalBytes: &total}, nil
}

func (c *Client) List(ctx context.Context, parentID string, page cloud.PageRequest) (cloud.Page, error) {
	parentID = normalizeID(parentID)
	if page.Offset < 0 {
		return cloud.Page{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("negative page offset"))
	}
	if page.Limit <= 0 {
		page.Limit = defaultPageSize
	}
	if page.Limit > maxPageSize {
		page.Limit = maxPageSize
	}
	var files *[]pan115sdk.File
	err := c.waitReadAndCall(ctx, c.readLimiter(ctx), func() error {
		var err error
		files, err = c.sdk.ListPage(parentID, page.Offset, page.Limit)
		return err
	})
	if err != nil {
		return cloud.Page{}, mapError(err)
	}
	if files == nil {
		return cloud.Page{}, cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 returned an empty file page"))
	}
	items := make([]cloud.Item, 0, len(*files))
	for _, file := range *files {
		item, err := mapFile(file)
		if err != nil {
			return cloud.Page{}, err
		}
		items = append(items, item)
	}
	return cloud.Page{Items: items, Offset: page.Offset, HasMore: int64(len(items)) == page.Limit}, nil
}

func (c *Client) ResolveDirectory(ctx context.Context, providerPath string) (cloud.Item, error) {
	providerPath = strings.TrimSpace(providerPath)
	if providerPath == "" || !strings.HasPrefix(providerPath, "/") || strings.ContainsAny(providerPath, "\x00\r\n\\") {
		return cloud.Item{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 directory path is invalid"))
	}
	clean := path.Clean(providerPath)
	if clean == "/" {
		return cloud.Item{ID: "0", Name: "115 网盘", IsDir: true}, nil
	}
	sdk, ok := c.sdk.(directoryPathSDK)
	if !ok {
		return cloud.Item{}, cloud.Error(cloud.CodeUnavailable, false, errors.New("115 directory path resolver is unavailable"))
	}
	var response *pan115sdk.APIGetDirIDResp
	if err := c.waitReadAndCall(ctx, c.readLimiter(ctx), func() error {
		var callErr error
		response, callErr = sdk.DirName2CID(clean)
		return callErr
	}); err != nil {
		return cloud.Item{}, mapError(err)
	}
	directoryID := strings.TrimSpace(string(response.CategoryID))
	// DirName2CID reports a missing non-root path as id=0 on some 115
	// endpoints. ID 0 is the provider root, so accepting it here silently
	// redirects a planned nested transfer to the drive root. Only an explicit
	// request for "/" may resolve to 0 (handled above).
	if response == nil || directoryID == "" || directoryID == "0" || directoryID == "-1" {
		return cloud.Item{}, cloud.Error(cloud.CodeNotFound, false, errors.New("115 directory path was not found"))
	}
	return cloud.Item{ID: directoryID, Name: path.Base(clean), IsDir: true}, nil
}

// ListTree uses 115's recursive file enumeration together with its descendant
// folder stream. It stays on the background lane so interactive navigation and
// active transfers retain one shared provider call slot.
func (c *Client) ListTree(ctx context.Context, rootID string, maxEntries int) (cloud.TreeResult, error) {
	result := cloud.TreeResult{Entries: make([]cloud.TreeEntry, 0)}
	err := c.StreamTree(ctx, rootID, maxEntries, func(batch cloud.TreeBatch) error {
		result.Directories = append(result.Directories, batch.Directories...)
		result.Entries = append(result.Entries, batch.Entries...)
		result.Partial = result.Partial || batch.Partial
		return nil
	})
	return result, err
}

// StreamTree enumerates recursive 115 file pages concurrently while emitting
// them in deterministic offset order. Provider request concurrency remains
// separate from the 128 local processing workers in medialibrary.
func (c *Client) StreamTree(ctx context.Context, rootID string, maxEntries int, emit func(cloud.TreeBatch) error) error {
	rootID = normalizeID(rootID)
	if rootID == "0" {
		return cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 root has no bulk tree identity"))
	}
	if emit == nil {
		return cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 bulk tree consumer is unavailable"))
	}
	root, err := c.Stat(cloud.WithReadClass(ctx, cloud.ReadClassBackground), rootID)
	if err != nil {
		return err
	}
	if !root.IsDir || root.PickCode == "" {
		return cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 bulk tree root is invalid"))
	}
	if maxEntries <= 0 {
		maxEntries = 250000
	}
	tuning := cloud.TreeScanTuningFromContext(ctx)
	concurrency := tuning.Concurrency
	if concurrency <= 0 {
		concurrency = 2
	} else if concurrency > maxBackgroundCalls {
		concurrency = maxBackgroundCalls
	}
	ratePerSecond := tuning.RatePerSecond
	if ratePerSecond <= 0 {
		ratePerSecond = 2
	} else if ratePerSecond > 1000 {
		ratePerSecond = 1000
	}
	bulkLimiter := rate.NewLimiter(rate.Limit(ratePerSecond), max(1, concurrency))
	started := time.Now()
	folders, err := c.loadTreeFoldersWithLimiter(ctx, root.PickCode, bulkLimiter)
	if err != nil {
		return err
	}
	folderPaths, err := buildTreeFolderPaths(rootID, folders)
	if err != nil {
		return cloud.Error(cloud.CodeResponseInvalid, true, err)
	}
	directories := make([]cloud.TreeEntry, 0, len(folders))
	for _, folder := range folders {
		directories = append(directories, cloud.TreeEntry{Item: cloud.Item{ID: folder.ID, ParentID: folder.ParentID, Name: folder.Name, IsDir: true}, RelativePath: folderPaths[folder.ID]})
	}
	if tuning.Progress != nil {
		tuning.Progress(cloud.TreeScanProgress{Phase: "folders", BatchEntries: len(folders), Duration: time.Since(started)})
	}

	type filePage struct {
		offset int64
		files  []pan115sdk.File
		total  int64
		err    error
	}
	loadPage := func(callCtx context.Context, offset int64) filePage {
		var files []pan115sdk.File
		var total int64
		err := c.waitReadAndCall(cloud.WithReadClass(callCtx, cloud.ReadClassBackground), bulkLimiter, func() error {
			var callErr error
			files, total, callErr = c.sdk.ListTreeFiles(rootID, offset, bulkTreePageSize)
			return callErr
		})
		return filePage{offset: offset, files: files, total: total, err: err}
	}
	first := loadPage(ctx, 0)
	if first.err != nil {
		return mapError(first.err)
	}
	if len(first.files) == 0 && first.total > 0 {
		return cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 bulk file page made no progress"))
	}
	limit := first.total
	partial := limit > int64(maxEntries)
	if limit > int64(maxEntries) {
		limit = int64(maxEntries)
	}
	pageCount := int((limit + bulkTreePageSize - 1) / bulkTreePageSize)
	if pageCount == 0 {
		return emit(cloud.TreeBatch{Offset: 0, Total: first.total, Partial: partial, Directories: directories})
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	offsets := make(chan int64, concurrency)
	pages := make(chan filePage, concurrency)
	var workers sync.WaitGroup
	workerCount := min(concurrency, max(0, pageCount-1))
	workers.Add(workerCount)
	for worker := 0; worker < workerCount; worker++ {
		go func() {
			defer workers.Done()
			for offset := range offsets {
				page := loadPage(workCtx, offset)
				select {
				case pages <- page:
				case <-workCtx.Done():
					return
				}
			}
		}()
	}
	go func() {
		workers.Wait()
		close(pages)
	}()
	nextScheduledOffset := int64(1) * bulkTreePageSize
	endOffset := int64(pageCount) * bulkTreePageSize
	offsetsClosed := false
	scheduleNext := func() {
		if nextScheduledOffset >= endOffset {
			if !offsetsClosed {
				close(offsets)
				offsetsClosed = true
			}
			return
		}
		offsets <- nextScheduledOffset
		nextScheduledOffset += bulkTreePageSize
	}
	for scheduled := 0; scheduled < workerCount; scheduled++ {
		scheduleNext()
	}
	defer func() {
		if !offsetsClosed {
			close(offsets)
		}
	}()

	pending := map[int64]filePage{0: first}
	nextOffset := int64(0)
	emitted := 0
	batchNumber := 0
	emitReady := func(page filePage) error {
		if page.err != nil {
			return mapError(page.err)
		}
		if page.total != first.total {
			return cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 bulk file total changed during enumeration"))
		}
		remaining := maxEntries - emitted
		if remaining <= 0 {
			return nil
		}
		expected := int(min(bulkTreePageSize, limit-page.offset))
		if expected < 0 || len(page.files) < expected {
			return cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 bulk file page was incomplete"))
		}
		if len(page.files) > expected {
			page.files = page.files[:expected]
		}
		if len(page.files) > remaining {
			page.files = page.files[:remaining]
		}
		entries, invalid := buildTreeEntriesFromPaths(folderPaths, page.files)
		emitted += len(page.files)
		batchNumber++
		// Invalid provider rows are isolated instead of failing the whole scan,
		// but they make deletion proof incomplete. Propagate partial so callers
		// retain the previous catalog rows until a clean snapshot succeeds.
		batch := cloud.TreeBatch{Offset: page.offset, Total: first.total, Entries: entries, Partial: partial || invalid > 0}
		if page.offset == 0 {
			batch.Directories = directories
		}
		if err := emit(batch); err != nil {
			return err
		}
		if tuning.Progress != nil {
			tuning.Progress(cloud.TreeScanProgress{Phase: "files", Batch: batchNumber, BatchEntries: len(page.files), Enumerated: emitted, Total: first.total, Duration: time.Since(started)})
		}
		return nil
	}
	for nextOffset < int64(pageCount)*bulkTreePageSize {
		if page, ok := pending[nextOffset]; ok {
			delete(pending, nextOffset)
			if err := emitReady(page); err != nil {
				cancel()
				return err
			}
			// Keep at most `concurrency` fetched-or-in-flight pages ahead of the
			// ordered consumer. A slow earlier page therefore cannot turn the
			// reorder map into an entire-library buffer.
			if page.offset > 0 {
				scheduleNext()
			}
			nextOffset += bulkTreePageSize
			continue
		}
		page, ok := <-pages
		if !ok {
			return cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 bulk file pages ended early"))
		}
		pending[page.offset] = page
	}
	return nil
}

func (c *Client) loadTreeFoldersWithLimiter(ctx context.Context, pickCode string, limiter *rate.Limiter) ([]bulkFolder, error) {
	folders := make([]bulkFolder, 0)
	for page := int64(1); ; page++ {
		var items []bulkFolder
		var more bool
		err := c.waitReadAndCall(cloud.WithReadClass(ctx, cloud.ReadClassBackground), limiter, func() error {
			var err error
			items, more, err = c.sdk.ListTreeFolders(pickCode, page, bulkFolderPageSize)
			return err
		})
		if err != nil {
			return nil, mapError(err)
		}
		folders = append(folders, items...)
		if !more {
			return folders, nil
		}
	}
}

func buildTreeFolderPaths(rootID string, folders []bulkFolder) (map[string]string, error) {
	nodes := map[string]bulkFolder{rootID: {ID: rootID}}
	for _, folder := range folders {
		if folder.ID == "" || folder.ParentID == "" || folder.Name == "" || strings.ContainsAny(folder.Name, "\x00\r\n/") {
			return nil, errors.New("115 returned an invalid bulk folder")
		}
		nodes[folder.ID] = folder
	}
	paths := map[string]string{rootID: ""}
	var folderPath func(string, map[string]struct{}) (string, error)
	folderPath = func(id string, visiting map[string]struct{}) (string, error) {
		if resolved, ok := paths[id]; ok {
			return resolved, nil
		}
		if _, cycle := visiting[id]; cycle {
			return "", errors.New("115 bulk folder cycle")
		}
		node, ok := nodes[id]
		if !ok {
			return "", errors.New("115 bulk folder parent is missing")
		}
		visiting[id] = struct{}{}
		parent, err := folderPath(node.ParentID, visiting)
		delete(visiting, id)
		if err != nil {
			return "", err
		}
		paths[id] = parent + "/" + node.Name
		return paths[id], nil
	}
	for _, folder := range folders {
		if _, err := folderPath(folder.ID, map[string]struct{}{}); err != nil {
			return nil, err
		}
	}
	return paths, nil
}

func buildTreeEntriesFromPaths(paths map[string]string, files []pan115sdk.File) ([]cloud.TreeEntry, int) {
	entries := make([]cloud.TreeEntry, 0, len(files))
	invalid := 0
	for _, file := range files {
		item, err := mapFile(file)
		if err != nil || item.IsDir || strings.ContainsAny(item.Name, "\x00\r\n/") {
			invalid++
			continue
		}
		parent, ok := paths[item.ParentID]
		if !ok {
			invalid++
			continue
		}
		entries = append(entries, cloud.TreeEntry{Item: item, RelativePath: parent + "/" + item.Name})
	}
	return entries, invalid
}

func (c *Client) Stat(ctx context.Context, itemID string) (cloud.Item, error) {
	itemID = normalizeID(itemID)
	if itemID == "0" {
		return cloud.Item{ID: "0", ParentID: "", Name: "115 网盘", IsDir: true}, nil
	}
	var file *pan115sdk.File
	err := c.waitReadAndCall(ctx, c.readLimiter(ctx), func() error {
		var err error
		file, err = c.sdk.GetFile(itemID)
		return err
	})
	if err != nil {
		return cloud.Item{}, mapError(err)
	}
	if file == nil {
		return cloud.Item{}, cloud.Error(cloud.CodeNotFound, false, errors.New("115 item was not found"))
	}
	return mapFile(*file)
}

func (c *Client) DirectURL(ctx context.Context, request cloud.DirectURLRequest) (cloud.TemporaryURL, error) {
	request.UserAgent = strings.TrimSpace(request.UserAgent)
	pickCode := strings.TrimSpace(request.PickCode)
	if pickCode == "" {
		item, err := c.Stat(ctx, request.FileID)
		if err != nil {
			return cloud.TemporaryURL{}, err
		}
		if item.IsDir || item.PickCode == "" {
			return cloud.TemporaryURL{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 item has no download identity"))
		}
		pickCode = item.PickCode
	}
	var info *pan115sdk.DownloadInfo
	err := c.waitAndCall(ctx, c.directRate, func() error {
		var err error
		info, err = c.sdk.DownloadWithUA(pickCode, request.UserAgent)
		return err
	})
	if err != nil {
		return cloud.TemporaryURL{}, mapError(err)
	}
	if info == nil || !info.Url.Valid || strings.TrimSpace(info.Url.Url) == "" {
		return cloud.TemporaryURL{}, cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 returned no direct URL"))
	}
	parsed, err := url.Parse(info.Url.Url)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil {
		return cloud.TemporaryURL{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 returned an invalid direct URL"))
	}
	// A downurl Set-Cookie can be optional. Internal reads keep it. Only
	// redirects check whether this URL works with the client UA alone.
	headers := make(http.Header)
	if request.UserAgent != "" {
		headers.Set("User-Agent", request.UserAgent)
	}
	if cookie := info.Header.Get("Cookie"); cookie != "" {
		needsCookie := true
		if request.ForRedirect {
			ok, err := c.checkRedirectRange(ctx, parsed, request.UserAgent, int64(info.FileSize))
			if err != nil {
				return cloud.TemporaryURL{}, cloud.Error(cloud.CodeUnavailable, true, err)
			}
			needsCookie = !ok
		}
		if needsCookie {
			headers.Set("Cookie", cookie)
		}
	}
	return cloud.TemporaryURL{URL: parsed.String(), Headers: headers, ExpiresAt: directURLExpiry(parsed, time.Now().UTC())}, nil
}

func newDownloadHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = 30 * time.Second
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(request *http.Request, previous []*http.Request) error {
			if len(previous) >= 3 {
				return errors.New("115 download redirected too many times")
			}
			if err := validateDownloadURL(request.URL); err != nil {
				return err
			}
			for key := range request.Header {
				if !strings.EqualFold(key, "User-Agent") && !strings.EqualFold(key, "Range") && !strings.EqualFold(key, "Accept-Encoding") {
					request.Header.Del(key)
				}
			}
			// A downurl Cookie belongs to its returned origin, not arbitrary
			// hosts reached later. Restore it only on that exact origin.
			sameOrigin := len(previous) > 0
			for _, prior := range previous {
				// validateDownloadURL permits HTTPS port 443 only, including
				// its omitted default spelling.
				if !strings.EqualFold(request.URL.Scheme, prior.URL.Scheme) || !strings.EqualFold(request.URL.Hostname(), prior.URL.Hostname()) {
					sameOrigin = false
				}
			}
			if sameOrigin {
				if cookie := previous[0].Header.Get("Cookie"); cookie != "" {
					request.Header.Set("Cookie", cookie)
				}
			}
			return nil
		},
	}
}

// OpenRead keeps the expiring CDN URL and its provider-required headers inside
// the 115 adapter. The caller receives only a stream and safe size/range facts.
func (c *Client) OpenRead(ctx context.Context, request cloud.ReadRequest) (cloud.ReadResult, error) {
	request.FileID = strings.TrimSpace(request.FileID)
	if request.FileID == "" || request.Offset < 0 {
		return cloud.ReadResult{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 read request is invalid"))
	}
	item, err := c.Stat(ctx, request.FileID)
	if err != nil {
		return cloud.ReadResult{}, err
	}
	if item.IsDir || item.Size < 0 || request.Offset > item.Size {
		return cloud.ReadResult{}, cloud.Error(cloud.CodeResponseInvalid, false, errors.New("115 read source is invalid"))
	}
	temporary, err := c.DirectURL(ctx, cloud.DirectURLRequest{FileID: item.ID, PickCode: item.PickCode, UserAgent: downloadBrowserUserAgent})
	if err != nil {
		return cloud.ReadResult{}, err
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, temporary.URL, nil)
	if err != nil {
		return cloud.ReadResult{}, cloud.Error(cloud.CodeResponseInvalid, false, err)
	}
	if err := validateDownloadURL(httpRequest.URL); err != nil {
		return cloud.ReadResult{}, cloud.Error(cloud.CodeResponseInvalid, false, err)
	}
	// These are the URL-specific requirements, separated from account API
	// credentials by sdkAdapter. Keep them inside the Server read boundary.
	httpRequest.Header = temporary.Headers.Clone()
	httpRequest.Header.Set("Accept-Encoding", "identity")
	if request.Offset > 0 {
		httpRequest.Header.Set("Range", fmt.Sprintf("bytes=%d-", request.Offset))
	}
	client := c.downloadHTTP
	if client == nil {
		client = newDownloadHTTPClient()
	}
	response, err := client.Do(httpRequest)
	if err != nil {
		return cloud.ReadResult{}, cloud.Error(cloud.CodeUnavailable, true, err)
	}
	accepted := request.Offset == 0
	if request.Offset > 0 {
		accepted = response.StatusCode == http.StatusPartialContent && validContentRangeStart(response.Header.Get("Content-Range"), request.Offset)
	}
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusPartialContent {
		_ = response.Body.Close()
		return cloud.ReadResult{}, cloud.Error(cloud.CodeUnavailable, response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500, fmt.Errorf("115 download returned HTTP %d", response.StatusCode))
	}
	if response.StatusCode == http.StatusPartialContent && !validContentRangeStart(response.Header.Get("Content-Range"), request.Offset) {
		_ = response.Body.Close()
		return cloud.ReadResult{}, cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 download returned an invalid content range"))
	}
	total := item.Size
	return cloud.ReadResult{Body: response.Body, OffsetAccepted: accepted, TotalSize: &total}, nil
}

func validContentRangeStart(value string, offset int64) bool {
	value = strings.TrimSpace(value)
	if !strings.HasPrefix(value, "bytes ") {
		return false
	}
	rangePart := strings.TrimPrefix(value, "bytes ")
	dash := strings.IndexByte(rangePart, '-')
	if dash <= 0 {
		return false
	}
	start, err := strconv.ParseInt(rangePart[:dash], 10, 64)
	return err == nil && start == offset
}

func (c *Client) guardCredential(ctx context.Context) error {
	c.stateMu.Lock()
	expired := c.authExpired
	c.stateMu.Unlock()
	if expired {
		return cloud.Error(cloud.CodeAuthExpired, false, nil)
	}
	if c.beforeCall != nil {
		return c.beforeCall(ctx)
	}
	return nil
}

func (c *Client) waitAndCall(ctx context.Context, limiter *rate.Limiter, call func() error) error {
	return c.waitAndCallMode(ctx, limiter, call, false)
}

// A durable resource-operation owner must not classify or release an SDK
// write while its context-less call still runs. The original operation owns
// this finite physical completion join, so a confirmed
// late identity can still reach the worker's existing cancellation cleanup.
func (c *Client) waitAndCallOwned(ctx context.Context, limiter *rate.Limiter, call func() error) error {
	return c.waitAndCallMode(ctx, limiter, call, true)
}

func (c *Client) waitAndCallMode(ctx context.Context, limiter *rate.Limiter, call func() error, join bool) error {
	waitStarted := time.Now()
	waitRecorded := false
	defer func() {
		if !waitRecorded {
			cloud.RecordProviderWait(ctx, time.Since(waitStarted))
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.guardCredential(ctx); err != nil {
		return err
	}
	if err := c.waitForRecovery(ctx); err != nil {
		return err
	}
	if err := limiter.Wait(ctx); err != nil {
		return err
	}
	if c.callSlots == nil {
		return errors.New("115 client is not initialized")
	}
	select {
	case c.callSlots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		<-c.callSlots
		return err
	}
	if err := c.guardCredential(ctx); err != nil {
		<-c.callSlots
		return err
	}
	cloud.RecordProviderWait(ctx, time.Since(waitStarted))
	waitRecorded = true
	done := make(chan error, 1)
	go func() {
		defer func() { <-c.callSlots }()
		callStarted := time.Now()
		err := ctx.Err()
		if err == nil {
			err = call()
		}
		cloud.RecordProviderCall(ctx, time.Since(callStarted))
		// Record the provider outcome in the calling generation even when the
		// caller's context is cancelled while the context-less SDK call is still
		// in flight. Otherwise a late 405/429 would be silently dropped and the
		// next operation could bypass the shared account recovery state.
		c.recordOutcome(err)
		err = c.withRecoveryTiming(err)
		if c.onCallResult != nil {
			c.onCallResult(mapError(err))
		}
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		if join {
			return <-done
		}
		return ctx.Err()
	}
}

func (c *Client) readLimiter(ctx context.Context) *rate.Limiter {
	switch cloud.ReadClassFromContext(ctx) {
	case cloud.ReadClassInteractive:
		if c.interactiveRate != nil {
			return c.interactiveRate
		}
	case cloud.ReadClassPipeline:
		if c.pipelineRate != nil {
			return c.pipelineRate
		}
	}
	return c.listRate
}

func (c *Client) waitReadAndCall(ctx context.Context, limiter *rate.Limiter, call func() error) error {
	if cloud.ReadClassFromContext(ctx) != cloud.ReadClassBackground || c.backgroundRead == nil {
		return c.waitAndCall(ctx, limiter, call)
	}
	select {
	case c.backgroundRead <- struct{}{}:
		defer func() { <-c.backgroundRead }()
	case <-ctx.Done():
		return ctx.Err()
	}
	return c.waitAndCall(ctx, limiter, call)
}

func (c *Client) waitForRecovery(ctx context.Context) error {
	c.stateMu.Lock()
	if c.authExpired {
		c.stateMu.Unlock()
		return cloud.Error(cloud.CodeAuthExpired, false, nil)
	}
	now := c.now()
	if c.circuitTil.After(now) {
		until := c.recoveryDeadlineLocked()
		c.stateMu.Unlock()
		return cloud.WithRetryNotBefore(errCircuitOpen, until, cloud.RetryReasonProviderCooldown)
	}
	until := c.backoffTil
	c.stateMu.Unlock()
	if !until.After(now) {
		return nil
	}
	timer := time.NewTimer(until.Sub(now))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return c.withRecoveryTiming(ctx.Err())
	case <-timer.C:
		return nil
	}
}

func (c *Client) recoveryDeadlineLocked() time.Time {
	until := c.backoffTil
	if c.circuitTil.After(until) {
		until = c.circuitTil
	}
	return until
}

func (c *Client) withRecoveryTiming(err error) error {
	if err == nil {
		return nil
	}
	if code, _ := cloud.ErrorInfo(mapError(err)); code != cloud.CodeRateLimited && code != cloud.CodeUnavailable {
		return err
	}
	c.stateMu.Lock()
	until, now := c.recoveryDeadlineLocked(), c.now()
	c.stateMu.Unlock()
	if !until.After(now) {
		return err
	}
	return cloud.WithRetryNotBefore(err, until, cloud.RetryReasonProviderCooldown)
}

func (c *Client) recordOutcome(err error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if err != nil {
		if code, _ := cloud.ErrorInfo(mapError(err)); code == cloud.CodeAuthExpired {
			c.authExpired = true
			return
		}
	}
	if err == nil {
		// Calls already in flight when another endpoint reports risk can finish
		// successfully afterwards. Such a late success must not erase the shared
		// account backoff/circuit before its bounded recovery window has elapsed.
		now := c.now()
		if c.backoffTil.After(now) || c.circuitTil.After(now) {
			return
		}
		c.riskFails = 0
		c.transientFails = 0
		c.backoffTil = time.Time{}
		c.circuitTil = time.Time{}
		return
	}
	if !isRiskResponse(err) {
		if !isTransientResponse(err) {
			c.transientFails = 0
			return
		}
		c.transientFails++
		// One or two isolated network failures stay item-local. Only a repeated
		// streak changes the shared account recovery state.
		if c.transientFails < 3 {
			return
		}
		delay := 2 * time.Second
		for attempt := 3; attempt < c.transientFails && delay < time.Minute; attempt++ {
			delay *= 2
		}
		if delay > time.Minute {
			delay = time.Minute
		}
		c.backoffTil = c.now().Add(delay + c.jitter())
		if c.transientFails >= 6 {
			c.circuitTil = c.now().Add(time.Minute)
		}
		return
	}
	c.transientFails = 0
	c.riskFails++
	delay := 2 * time.Second
	for attempt := 1; attempt < c.riskFails && delay < 2*time.Minute; attempt++ {
		delay *= 2
	}
	if delay > 2*time.Minute {
		delay = 2 * time.Minute
	}
	delay += c.jitter()
	c.backoffTil = c.now().Add(delay)
	if c.riskFails >= 3 {
		c.circuitTil = c.now().Add(5 * time.Minute)
	}
}

func defaultJitter() time.Duration {
	return time.Duration(time.Now().UnixNano() % int64(time.Second))
}

func isRiskResponse(err error) bool {
	var wire *offlineWireFailure
	if errors.As(err, &wire) && wire.risk {
		return true
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "429") || strings.Contains(message, "405") || strings.Contains(message, "rate") || strings.Contains(message, "频繁") || strings.Contains(message, "风控")
}

func isTransientResponse(err error) bool {
	var wire *offlineWireFailure
	if errors.As(err, &wire) && wire.transient {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var timeout interface{ Timeout() bool }
	if errors.As(err, &timeout) && timeout.Timeout() {
		return true
	}
	message := strings.ToLower(err.Error())
	for _, marker := range []string{"timeout", "timed out", "connection reset", "connection refused", "broken pipe", "unexpected eof", "temporarily unavailable", "http 502", "http 503", "http 504", "网络超时", "连接重置"} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}

func mapFile(file pan115sdk.File) (cloud.Item, error) {
	id := strings.TrimSpace(file.FileID)
	if id == "" || strings.ContainsAny(id, "\x00\r\n/") || strings.ContainsAny(file.ParentID, "\x00\r\n/") || strings.ContainsAny(file.Name, "\x00\r\n/") {
		return cloud.Item{}, cloud.Error(cloud.CodeResponseInvalid, true, errors.New("115 returned an invalid item"))
	}
	return cloud.Item{ID: id, ParentID: strings.TrimSpace(file.ParentID), Name: strings.TrimSpace(file.Name), IsDir: file.IsDirectory, Size: file.Size, SHA1: strings.TrimSpace(file.Sha1), PickCode: strings.TrimSpace(file.PickCode), CreatedAt: file.CreateTime, ModifiedAt: file.UpdateTime}, nil
}

func normalizeID(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "0"
	}
	return value
}

func directURLExpiry(parsed *url.URL, now time.Time) time.Time {
	for _, key := range []string{"expires", "expire", "exp", "t"} {
		value, err := strconv.ParseInt(parsed.Query().Get(key), 10, 64)
		if err == nil && value > now.Unix()+30 && value < now.Add(24*time.Hour).Unix() {
			return time.Unix(value, 0).UTC()
		}
	}
	return now.Add(4 * time.Minute)
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	var providerError *cloud.ProviderError
	if errors.As(err, &providerError) {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return cloud.Error(cloud.CodeUnavailable, true, err)
	}
	if errors.Is(err, errCircuitOpen) {
		return cloud.Error(cloud.CodeRateLimited, true, err)
	}
	if errors.Is(err, pan115sdk.ErrBadCookie) || errors.Is(err, pan115sdk.ErrNotLogin) {
		return cloud.Error(cloud.CodeAuthExpired, false, err)
	}
	if errors.Is(err, pan115sdk.ErrOfflineNoTimes) {
		return cloud.Error(cloud.CodeOfflineNoQuota, false, err)
	}
	if errors.Is(err, pan115sdk.ErrOfflineInvalidLink) {
		return cloud.Error(cloud.CodeOfflineBadLink, false, err)
	}
	if errors.Is(err, pan115sdk.ErrOfflineTaskExisted) {
		return cloud.Error(cloud.CodeOfflineTaskExists, false, err)
	}
	if errors.Is(err, pan115sdk.ErrSharedInvalid) || errors.Is(err, pan115sdk.ErrSharedNotFound) {
		return cloud.Error(cloud.CodeShareInvalid, false, err)
	}
	message := strings.ToLower(err.Error())
	if isRiskResponse(err) {
		return cloud.Error(cloud.CodeRateLimited, true, err)
	}
	if strings.Contains(message, "not found") || strings.Contains(message, "不存在") {
		return cloud.Error(cloud.CodeNotFound, false, err)
	}
	return cloud.Error(cloud.CodeUnavailable, true, err)
}

// The pinned SDK performs GetUser when UserID is empty. Finish that read before
// recording the original native Add boundary; never place a mutable recorder on
// the cached SDK/HTTP client shared by concurrent operations.
func (s *sdkAdapter) AddOfflineTaskURIsContext(ctx context.Context, uris []string, directory string) ([]string, error) {
	s.nativeUIDMu.Lock()
	if s.UserID <= 0 {
		user, err := s.GetUser()
		if err != nil {
			s.nativeUIDMu.Unlock()
			return nil, err
		}
		if user == nil || user.UserID <= 0 {
			s.nativeUIDMu.Unlock()
			return nil, cloud.Error(cloud.CodeResponseInvalid, false, nil)
		}
		s.UserID = user.UserID
	}
	s.nativeUIDMu.Unlock()
	if err := cloud.RecordOfflineDispatch(ctx, time.Now().UTC()); err != nil {
		return nil, err
	}
	return s.Pan115Client.AddOfflineTaskURIs(uris, directory)
}
func (c *Client) addOfflineURIs(ctx context.Context, uris []string, directory string) ([]string, error) {
	if sdk, ok := c.sdk.(interface {
		AddOfflineTaskURIsContext(context.Context, []string, string) ([]string, error)
	}); ok {
		return sdk.AddOfflineTaskURIsContext(ctx, uris, directory)
	}
	if err := cloud.RecordOfflineDispatch(ctx, c.now()); err != nil {
		return nil, err
	}
	return c.sdk.AddOfflineTaskURIs(uris, directory)
}
