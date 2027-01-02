package pan115

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	pan115sdk "github.com/SheltonZhu/115driver/pkg/driver"
	"github.com/go-resty/resty/v2"
)

// Verify the exact URL once on a redirect cache miss. A successful HEAD or
// a generic 200 (including login pages) does not establish a playable range.
func (c *Client) checkRedirectRange(ctx context.Context, target *url.URL, userAgent string, size int64) (bool, error) {
	if err := validateDownloadURL(target); err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, defaultTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return false, errors.New("invalid 115 playback URL")
	}
	// An explicit empty value prevents Go from supplying its default UA.
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Range", "bytes=0-0")
	req.Header.Set("Accept-Encoding", "identity")
	client := *c.downloadHTTP
	client.Jar = nil
	resp, err := client.Do(req)
	if err != nil {
		return false, errors.New("115 playback range unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return false, nil
	}
	total, prefix := strings.CutPrefix(resp.Header.Get("Content-Range"), "bytes 0-0/")
	length, parseErr := strconv.ParseInt(total, 10, 64)
	if resp.StatusCode != http.StatusPartialContent || !prefix || parseErr != nil || length < 1 || (size > 0 && length != size) {
		return false, errors.New("115 playback range not confirmed")
	}
	var one [1]byte
	_, err = io.ReadFull(resp.Body, one[:])
	return err == nil, err
}

// DownloadWithUA keeps the downurl response credentials separate from the
// account headers that the SDK otherwise mixes into DownloadInfo.Header.
func (s *sdkAdapter) DownloadWithUA(pickCode, userAgent string) (*pan115sdk.DownloadInfo, error) {
	sdk, headers := s.downloadClient(userAgent)
	info, err := sdk.DownloadWithUA(pickCode, userAgent)
	if info != nil {
		info.Header = headers
	}
	return info, err
}

func (s *sdkAdapter) downloadClient(userAgent string) (*pan115sdk.Pan115Client, http.Header) {
	sdk := s.requestClient(context.Background())
	headers := make(http.Header)
	if userAgent != "" {
		headers.Set("User-Agent", userAgent)
	}
	accountCookies := map[string]bool{"UID": true, "CID": true, "SEID": true, "KID": true}
	configured := &http.Request{Header: sdk.Client.Header}
	for _, cookie := range append(configured.Cookies(), sdk.Client.Cookies...) {
		accountCookies[strings.ToUpper(cookie.Name)] = true
	}
	sdk.Client.OnAfterResponse(func(_ *resty.Client, response *resty.Response) error {
		request := response.RawResponse.Request
		if request == nil || request.URL.Scheme+"://"+request.URL.Host+request.URL.Path != pan115sdk.ApiDownloadGetUrl {
			return nil
		}
		for _, cookie := range request.Cookies() {
			accountCookies[strings.ToUpper(cookie.Name)] = true
		}
		headers.Del("Cookie")
		download := &http.Request{Header: headers}
		for _, cookie := range response.Cookies() {
			if !accountCookies[strings.ToUpper(cookie.Name)] && cookie.MaxAge >= 0 {
				// AddCookie emits only name/value, never Set-Cookie attributes.
				download.AddCookie(cookie)
			}
		}
		return nil
	})
	return sdk, headers
}
