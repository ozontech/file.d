package http_request

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ozontech/file.d/cfg"
)

// ! config-params
// ^ config-params
type Config struct {
	// > @3@4@5@6
	// >
	// > Parameters to use in the address template and in the query string.
	// > Each parameter is available in the `address` template as `{{ .name }}`
	// > and is also added to the query string, even if it is already used in the template.
	// > Every parameter referenced in the address template must be defined here.
	// > Parameter values are URL-escaped before being substituted into the address.
	// > The `default` template function can be used as a fallback:
	// > `{{ .id | default "unknown" }}`.
	// > If a parameter used in the address template is missing in the event and has no `default`,
	// > the event is skipped (or fails if `fail_on_error` is enabled).
	Params map[string]string `json:"params"` // *

	// > @3@4@5@6
	// >
	// > HTTP method to use.
	Method string `json:"method" default:"POST" options:"POST|GET|PATCH"` // *

	// > @3@4@5@6
	// >
	// > URL address to send requests to. Only `http` and `https` schemes are supported.
	// > Example: `http://localhost:8080/api/v1/events`
	Address string `json:"address" required:"true"` // *

	// > @3@4@5@6
	// >
	// > Timeout for the HTTP request. Must be positive.
	Timeout  cfg.Duration `json:"timeout" default:"5s" parse:"duration"` // *
	Timeout_ time.Duration

	// > @3@4@5@6
	// >
	// > Value of the Content-Type header.
	ContentType string `json:"content_type" default:"application/json"` // *

	// > @3@4@5@6
	// >
	// > Field name to store the HTTP response body.
	ResponseField string `json:"response_field" default:""` // *

	// > @3@4@5@6
	// >
	// > Maximum size of the HTTP response body.
	// > Format: `<number> <unit>`, for example `10 MiB` or `500 KB`.
	// > `0 B` disables the limit.
	MaxResponseBodySize  string `json:"max_response_body_size" default:"10 MiB" parse:"data_unit"` // *
	MaxResponseBodySize_ uint

	// > @3@4@5@6
	// >
	// > Behavior when the response body exceeds `max_response_body_size`:
	// > * **`fail`** - the request is considered failed and is not retried;
	// > * **`truncate`** - the response body is truncated to `max_response_body_size`;
	// > * **`skip`** - the response body is ignored, the event is passed through unchanged.
	MaxResponseBodySizeAction string `json:"max_response_body_size_action" default:"fail" options:"fail|truncate|skip"` // *

	// > @3@4@5@6
	// >
	// > Force HTTP/2 for the request. Only supported for https addresses.
	// > If the server doesn't support HTTP/2 or the connection can't be
	// > established, the client falls back to HTTP/1.1.
	ForceHTTP2 bool `json:"force_http2" default:"false"` // *

	// > @3@4@5@6
	// >
	// > Custom headers to add to the HTTP request.
	Headers map[string]string `json:"headers"` // *

	// > @3@4@5@6
	// >
	// > Number of retry attempts for failed HTTP requests.
	// > A negative value means unlimited attempts, bounded by `max_elapsed_time`.
	// > Uses exponential backoff strategy between retries.
	// > If all retries fail, the event is passed through without being sent.
	Retry int `json:"retry" default:"10"` // *

	// > @3@4@5@6
	// >
	// > Initial interval for exponential backoff between retries. Must be positive.
	Retention  cfg.Duration `json:"retention" default:"50ms" parse:"duration"` // *
	Retention_ time.Duration

	// > @3@4@5@6
	// >
	// > Multiplier for exponential increase of retry interval.
	// > Each retry interval will be multiplied by this value. Must be positive.
	RetentionExponentMultiplier int `json:"retention_exponentially_multiplier" default:"2"` // *

	// > @3@4@5@6
	// >
	// > Maximum total time spent retrying a single request, including the time
	// > spent executing requests. Zero disables the limit. Must be non-negative.
	MaxElapsedTime  cfg.Duration `json:"max_elapsed_time" default:"1m" parse:"duration"` // *
	MaxElapsedTime_ time.Duration

	// > @3@4@5@6
	// >
	// > List of HTTP status codes that are considered successful.
	// > Defaults to `[200]` when omitted. Must not be empty.
	// > Each code must be a known HTTP status code, otherwise the config is rejected.
	SuccessCodes []int `json:"success_codes" default:"200"` // *

	// > @3@4@5@6
	// >
	// > TLS configuration for the HTTP client.
	// >
	// > `TLSConfig` params:
	// > * **`ca_cert`** *`string`* - path or content of a PEM-encoded CA file
	// > * **`client_cert`** *`string`* - path or content of a PEM-encoded client certificate file
	// > * **`client_key`** *`string`* - path or content of a PEM-encoded client key file
	// > * **`insecure`** *`bool`* - if set, the client will skip SSL/TLS verification
	// >
	// > `client_cert` and `client_key` must be set together.
	TLS cfg.TLSConfig `json:"tls" child:"true"` // *

	// > @3@4@5@6
	// >
	// > Prefix added to metric names for better organization.
	// > Useful when running multiple instances to avoid metric name collisions.
	// > Leave empty for default metric naming.
	MetricPrefix string `json:"metric_prefix" default:""` // *

	// > @3@4@5@6
	// >
	// > If set to false, errors will be logged instead of causing a fatal failure.
	// > Useful for non-critical pipelines where you want to avoid stopping the entire pipeline on template errors.
	FailOnError bool `json:"fail_on_error" default:"false"` // *
}

func validateRequiredParams(required map[string]struct{}, paramFields map[string][]string) error {
	for name := range required {
		if _, ok := paramFields[name]; !ok {
			return fmt.Errorf("required address template parameter %q is not defined in 'params'", name)
		}
	}
	return nil
}

func validateRetryConfig(config *Config) error {
	if config.Timeout_ <= 0 {
		return errors.New("'timeout' must be positive")
	}
	if config.Retention_ <= 0 {
		return errors.New("'retention' must be positive")
	}
	if config.RetentionExponentMultiplier <= 0 {
		return errors.New("'retention_exponentially_multiplier' must be positive")
	}
	if config.MaxElapsedTime_ < 0 {
		return errors.New("'max_elapsed_time' can't be negative")
	}
	return nil
}

func validateSuccessCodes(codes []int) error {
	if len(codes) == 0 {
		return errors.New("'success_codes' must not be empty")
	}
	for _, code := range codes {
		if http.StatusText(code) == "" {
			return fmt.Errorf("'success_codes' contains unknown HTTP status code %d", code)
		}
	}
	return nil
}

func validateForceHTTP2(forceHTTP2, isTLS bool) error {
	if forceHTTP2 && !isTLS {
		return errors.New("force_http2 is only supported for https addresses")
	}
	return nil
}

const defaultIdleConnTimeout = 90 * time.Second

// newHTTPClient builds an HTTP client using the given TLS config.
// HTTP/2 is enabled only when forceHTTP2 is true; otherwise it is disabled and
// the client always uses HTTP/1.1. Redirects are not followed to match the
// previous fasthttp-based behavior.
func newHTTPClient(forceHTTP2 bool, tlsConfig *tls.Config) *http.Client {
	transport := &http.Transport{
		TLSClientConfig:    tlsConfig,
		ForceAttemptHTTP2:  forceHTTP2,
		DisableCompression: true,
		IdleConnTimeout:    defaultIdleConnTimeout,
	}
	if !forceHTTP2 {
		transport.TLSNextProto = make(map[string]func(string, *tls.Conn) http.RoundTripper)
	}

	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func validateTLSConfig(tlsConfig *cfg.TLSConfig) error {
	if tlsConfig == nil {
		return nil
	}
	if (tlsConfig.ClientCert == "") != (tlsConfig.ClientKey == "") {
		return fmt.Errorf("both client_cert and client_key must be set")
	}
	return nil
}

func getAddrFromURL(rawURL string) (string, bool, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", false, fmt.Errorf("invalid URL: %w", err)
	}

	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false, fmt.Errorf("unsupported URL scheme %q: only http and https are supported", u.Scheme)
	}

	host := u.Hostname()
	if host == "" {
		return "", false, errors.New("URL host is empty")
	}

	port := u.Port()
	isTLS := scheme == "https"

	if port == "" {
		if isTLS {
			port = "443"
		} else {
			port = "80"
		}
	}

	return net.JoinHostPort(host, port), isTLS, nil
}
