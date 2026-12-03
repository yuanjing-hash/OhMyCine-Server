package pan115

import (
	"context"
	"net/http"
	"strings"

	pan115sdk "github.com/SheltonZhu/115driver/pkg/driver"
	"github.com/go-resty/resty/v2"
)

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
