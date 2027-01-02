package pan115

import (
	"context"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"testing"
	"time"

	pan115sdk "github.com/SheltonZhu/115driver/pkg/driver"
	"github.com/yuanjing-hash/OhMyCine-Server/pkg/cloud"
	"golang.org/x/time/rate"
)

type directURLSDK struct {
	*bulkSDK
	info      *pan115sdk.DownloadInfo
	pickCode  string
	userAgent string
}

func (s *directURLSDK) DownloadWithUA(pickCode, userAgent string) (*pan115sdk.DownloadInfo, error) {
	s.pickCode = pickCode
	s.userAgent = userAgent
	return s.info, nil
}

func (s *directURLSDK) GetFile(id string) (*pan115sdk.File, error) {
	return &pan115sdk.File{FileID: id, ParentID: "parent", Name: "video.mkv", Size: 4, PickCode: "pickcode"}, nil
}

func TestDirectURLNormalizesSDKAcquisitionHeadersToUserAgentRequirement(t *testing.T) {
	const userAgent = "Emby Web/4.9.5.0"
	sdk := &directURLSDK{
		bulkSDK: &bulkSDK{},
		info: &pan115sdk.DownloadInfo{
			Url: pan115sdk.FileDownloadUrl{Url: "https://cdn.example.test/video?expires=1787300000", Valid: true},
			Header: http.Header{
				"User-Agent":   {userAgent},
				"Content-Type": {"application/x-www-form-urlencoded"},
				"Referer":      {"https://115.com/"},
			},
		},
	}
	client := &Client{
		sdk: sdk, directRate: rate.NewLimiter(rate.Inf, 1), callSlots: make(chan struct{}, maxInFlightCalls),
		now: time.Now, jitter: func() time.Duration { return 0 },
	}

	temporary, err := client.DirectURL(context.Background(), cloud.DirectURLRequest{PickCode: "private-pickcode", UserAgent: "  " + userAgent + "  ", ForRedirect: true})
	if err != nil {
		t.Fatal(err)
	}
	if sdk.pickCode != "private-pickcode" || sdk.userAgent != userAgent {
		t.Fatalf("download binding pickcode=%q user-agent=%q", sdk.pickCode, sdk.userAgent)
	}
	if len(temporary.Headers) != 1 || temporary.Headers.Get("User-Agent") != userAgent {
		t.Fatalf("temporary headers were not normalized: names=%v", headerNames(temporary.Headers))
	}
	if temporary.Headers.Get("Cookie") != "" || temporary.Headers.Get("Referer") != "" || temporary.Headers.Get("Content-Type") != "" {
		t.Fatalf("SDK acquisition headers escaped provider boundary: names=%v", headerNames(temporary.Headers))
	}
}

func TestDownloadResponseAuthStaysScopedThroughReadAndRedirect(t *testing.T) {
	const userAgent = "test-player"
	jar, _ := cookiejar.New(nil)
	apiURL, _ := url.Parse(pan115sdk.ApiDownloadGetUrl)
	jar.SetCookies(apiURL, []*http.Cookie{{Name: "jar_auth", Value: "private", Secure: true}})
	api := &http.Client{Jar: jar, Transport: shareReadTransport(func(r *http.Request) (*http.Response, error) {
		if cookie, err := r.Cookie("UID"); err != nil || cookie.Value != "account" {
			t.Error("API request lost its account authentication")
		}
		if cookie, err := r.Cookie("jar_auth"); err != nil || cookie.Value != "private" {
			t.Error("API request lost its cookie-jar authentication")
		}
		return &http.Response{StatusCode: http.StatusOK, Request: r, Header: http.Header{
			"Content-Type": {"application/json"},
			"Set-Cookie":   {"UID=rotated-account; Path=/; Secure", "configured_auth=rotated; Path=/", "jar_auth=rotated; Path=/; Secure", "download_token=link-only; Path=/; HttpOnly; Secure", "removed=old; Max-Age=0"},
		}, Body: io.NopCloser(strings.NewReader(`{"state":true}`))}, nil
	})}
	sdk := pan115sdk.New(pan115sdk.WithClient(api))
	sdk.SetCookies(&http.Cookie{Name: "UID", Value: "account"}, &http.Cookie{Name: "configured_auth", Value: "private"})
	adapter := &sdkAdapter{Pan115Client: sdk}
	requestSDK, headers := adapter.downloadClient(userAgent)
	if _, err := requestSDK.NewRequest().Post(pan115sdk.ApiDownloadGetUrl); err != nil {
		t.Fatal(err)
	}
	if headers.Get("Cookie") != "download_token=link-only" || headers.Get("User-Agent") != userAgent {
		t.Fatal("downurl did not separate link authentication from account cookies and response attributes")
	}
	readSDK := &directURLSDK{bulkSDK: &bulkSDK{}, info: &pan115sdk.DownloadInfo{
		Url: pan115sdk.FileDownloadUrl{Url: "https://cdn.example.test/start", Valid: true}, Header: headers,
	}}
	// A response cookie alone does not prove that the CDN requires it.
	readSDK.info.FileSize = 4
	status := http.StatusPartialContent
	download := newDownloadHTTPClient()
	download.Transport = shareReadTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet || r.URL.String() != readSDK.info.Url.Url || r.UserAgent() != userAgent ||
			r.Header.Get("Range") != "bytes=0-0" || r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
			t.Error("direct playback check must use only the requested URL, range and client UA")
		}
		return &http.Response{StatusCode: status, Request: r, Header: http.Header{"Content-Range": {"bytes 0-0/4"}}, Body: io.NopCloser(strings.NewReader("b"))}, nil
	})
	client := &Client{sdk: readSDK, downloadHTTP: download, directRate: rate.NewLimiter(rate.Inf, 1), callSlots: make(chan struct{}, maxInFlightCalls), now: time.Now}
	request := cloud.DirectURLRequest{PickCode: "pickcode", UserAgent: userAgent, ForRedirect: true}
	link, err := client.DirectURL(context.Background(), request)
	if err != nil || link.URL != readSDK.info.Url.Url || len(link.Headers) != 1 || link.Headers.Get("User-Agent") != userAgent {
		t.Fatal("a proven anonymous range must allow direct playback")
	}
	status = http.StatusForbidden
	link, err = client.DirectURL(context.Background(), request)
	if err != nil || link.Headers.Get("Cookie") != "download_token=link-only" {
		t.Fatal("an authenticated-only URL must stay incompatible with redirects")
	}
	for _, foreignFirst := range []bool{false, true} {
		download := newDownloadHTTPClient()
		calls := 0
		download.Transport = shareReadTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			expectedCookie := "download_token=link-only"
			if r.URL.Host == "other.example.test" || foreignFirst && r.URL.Path == "/final" {
				expectedCookie = ""
			}
			if r.Header.Get("Cookie") != expectedCookie || r.Header.Get("Authorization") != "" || r.UserAgent() != downloadBrowserUserAgent {
				t.Error("read lost its scoped link authentication or restored it after crossing origins")
			}
			response := &http.Response{StatusCode: http.StatusOK, Request: r, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("body"))}
			if r.URL.Path == "/start" {
				response.StatusCode = http.StatusFound
				location := "https://cdn.example.test:443/next"
				if foreignFirst {
					location = "https://other.example.test/next"
				}
				response.Header.Set("Location", location)
			} else if r.URL.Path == "/next" {
				response.StatusCode = http.StatusFound
				location := "https://other.example.test/final"
				if foreignFirst {
					location = "https://cdn.example.test/final"
				}
				response.Header.Set("Location", location)
			}
			return response, nil
		})
		client := &Client{sdk: readSDK, downloadHTTP: download, listRate: rate.NewLimiter(rate.Inf, 1), directRate: rate.NewLimiter(rate.Inf, 1),
			callSlots: make(chan struct{}, maxInFlightCalls), now: time.Now, jitter: func() time.Duration { return 0 }}
		result, err := client.OpenRead(context.Background(), cloud.ReadRequest{FileID: "video"})
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(result.Body)
		_ = result.Body.Close()
		if err != nil || string(body) != "body" || calls != 3 {
			t.Fatalf("read did not complete through both redirects: calls=%d err=%v", calls, err)
		}
	}
}

func headerNames(headers http.Header) []string {
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	return names
}
