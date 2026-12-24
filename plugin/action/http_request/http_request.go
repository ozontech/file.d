package http_request

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"text/template"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/fd"
	"github.com/ozontech/file.d/metric"
	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/xtls"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

/*{ introduction
Makes HTTP requests with URL templating, query params, and custom headers. Writes response to event field. Supports retry with exponential backoff.
}*/

/*{ examples
```yaml
pipelines:
  example:
    ...
    actions:
    - type: http_request
      address: 'http://example.com/api/{{ .id | default "unknown" }}'
      method: GET
      content_type: "application/json"
      params:
        id: "field.id"
        user_id: "user"
      response_field: "http_response"
      retry: 3
      retention: 100ms
      timeout: 5s
    ...
```

Input event:
```json
{"field":{"id":"123"},"user":"alice"}
```

Resulting request:
```
GET http://example.com/api/123?id=123&user_id=alice
Content-Type: application/json
```

All params are added to the query string, even if they are also used in the address template.
In this example `id` is sent both in the path and in the query string.

}*/

type Plugin struct {
	config          *Config
	logger          *zap.Logger
	client          *http.Client
	requestsMetric  *metric.CounterVec
	latencyMetric   *metric.Histogram
	backoffStrategy backoff.BackOff
	paramFields     map[string][]string
	requiredParams  map[string]struct{}
	addressTmpl     *template.Template
	buf             bytes.Buffer
	ctx             context.Context
	cancel          context.CancelFunc
}

func init() {
	fd.DefaultPluginRegistry.RegisterAction(&pipeline.PluginStaticInfo{
		Type:    "http_request",
		Factory: factory,
	})
}

func factory() (pipeline.AnyPlugin, pipeline.AnyConfig) {
	return &Plugin{}, &Config{}
}

func (p *Plugin) Start(config pipeline.AnyConfig, params *pipeline.ActionPluginParams) error {
	p.config = config.(*Config)
	p.logger = params.Logger.Desugar()

	if err := validateRetryConfig(p.config); err != nil {
		return fmt.Errorf("failed to validate retry config: %w", err)
	}

	if err := validateSuccessCodes(p.config.SuccessCodes); err != nil {
		return fmt.Errorf("failed to validate success codes: %w", err)
	}

	_, isTLS, err := getAddrFromURL(p.config.Address)
	if err != nil {
		return fmt.Errorf("failed to get add from url, add=%s, err: %w", p.config.Address, err)
	}

	tlsConfig := &p.config.TLS

	if err := validateTLSConfig(tlsConfig); err != nil {
		return fmt.Errorf("failed to validate tls config: %w", err)
	}

	var tlsClientConfig *tls.Config
	if tlsConfig.CACert != "" || tlsConfig.ClientCert != "" || tlsConfig.ClientKey != "" || tlsConfig.Insecure {
		tlsBuilder := xtls.NewConfigBuilder()
		if tlsConfig.CACert != "" {
			if err := tlsBuilder.AppendCARoot(tlsConfig.CACert); err != nil {
				return fmt.Errorf("failed to append ca root: %w", err)
			}
		}
		if tlsConfig.ClientCert != "" && tlsConfig.ClientKey != "" {
			if err := tlsBuilder.AppendX509KeyPair(tlsConfig.ClientCert, tlsConfig.ClientKey); err != nil {
				return fmt.Errorf("failed to append x509 key pair: %w", err)
			}
		}
		tlsBuilder.SetSkipVerify(tlsConfig.Insecure)
		tlsClientConfig = tlsBuilder.Build()
	}

	if err := validateForceHTTP2(p.config.ForceHTTP2, isTLS); err != nil {
		return fmt.Errorf("failed to validate force http2, add=%s, err: %w", p.config.Address, err)
	}

	p.client = newHTTPClient(p.config.ForceHTTP2, tlsClientConfig)

	p.registerMetrics(params.MetricCtl, p.config.MetricPrefix)

	p.backoffStrategy = p.newBackoffStrategy()

	p.ctx, p.cancel = context.WithCancel(context.Background())

	p.paramFields = make(map[string][]string, len(p.config.Params))
	for name, fieldSelector := range p.config.Params {
		if fieldSelector == "" {
			return fmt.Errorf("param field selector (%s) must not be empty", name)
		}
		p.paramFields[name] = cfg.ParseFieldSelector(fieldSelector)
	}

	p.addressTmpl, err = newAddressTemplate(p.config.Address)
	if err != nil {
		return fmt.Errorf("invalid address template, address=%s, err: %w", p.config.Address, err)
	}
	p.requiredParams = getRequiredParams(p.addressTmpl)
	if err := validateRequiredParams(p.requiredParams, p.paramFields); err != nil {
		return fmt.Errorf("failed to validate required params, address=%s, err: %w", p.config.Address, err)
	}

	return nil
}

func (p *Plugin) Stop() {
	if p.cancel != nil {
		p.cancel()
	}
	if p.client != nil {
		p.client.CloseIdleConnections()
	}
}

func (p *Plugin) registerMetrics(ctl *metric.Ctl, prefix string) {
	var requestsMetricName string
	var latencyMetricName string
	if prefix == "" {
		requestsMetricName = "action_http_request_total"
		latencyMetricName = "action_http_request_latency_seconds"
	} else {
		requestsMetricName = fmt.Sprintf("action_%s_http_request_total", prefix)
		latencyMetricName = fmt.Sprintf("action_%s_http_request_latency_seconds", prefix)
	}

	p.requestsMetric = ctl.RegisterCounterVec(requestsMetricName, "Total HTTP requests", "result")
	p.latencyMetric = ctl.RegisterHistogram(latencyMetricName, "HTTP request latency in seconds", metric.SecondsBucketsDetailed)
}

const (
	maxResponseBodySizeActionFail     = "fail"
	maxResponseBodySizeActionTruncate = "truncate"
	maxResponseBodySizeActionSkip     = "skip"
)

var errResponseBodyTooLarge = errors.New("http response body exceeds max_response_body_size")

func (p *Plugin) responseBodyReader(r io.Reader) io.Reader {
	maxSize := int64(p.config.MaxResponseBodySize_)
	if maxSize <= 0 {
		return r
	}
	return io.LimitReader(r, maxSize+1)
}

func (p *Plugin) readResponseBody(r io.Reader) ([]byte, error) {
	body, err := io.ReadAll(p.responseBodyReader(r))
	if err != nil {
		return nil, err
	}

	maxSize := int64(p.config.MaxResponseBodySize_)
	if maxSize > 0 && int64(len(body)) > maxSize {
		return body[:maxSize], errResponseBodyTooLarge
	}

	return body, nil
}

func (p *Plugin) handleOversizedResponseBody(address string, err error, extra ...zap.Field) error {
	fields := append([]zap.Field{
		zap.String("address", address),
		zap.String("method", p.config.Method),
	}, extra...)

	switch p.config.MaxResponseBodySizeAction {
	case maxResponseBodySizeActionSkip:
		p.logger.Warn("skipping oversized http response body", fields...)
	case maxResponseBodySizeActionTruncate:
		p.logger.Warn("truncating oversized http response body", fields...)
	default:
		p.logger.Error("http response body exceeds max_response_body_size", fields...)
		p.requestsMetric.WithLabelValues("error").Inc()
		return backoff.Permanent(err)
	}

	return nil
}

func (p *Plugin) Do(event *pipeline.Event) pipeline.ActionResult {
	// Reset backoff strategy for new attempt
	p.backoffStrategy.Reset()

	// Extract parameter values using pre-parsed field selectors.
	params := make(map[string]string, len(p.paramFields))
	for name, fields := range p.paramFields {
		value := event.Root.Dig(fields...).AsString()
		params[name] = value
	}

	// Check if required params are empty (no default filter)
	for fieldName := range p.requiredParams {
		if params[fieldName] == "" {
			return p.handleConfigError("required template field is empty",
				zapcore.WarnLevel,
				zap.String("field", fieldName),
				zap.String("address", p.config.Address),
			)
		}
	}

	// Build the address using template execution
	templateParams := make(map[string]string, len(params))
	for name, value := range params {
		templateParams[name] = escapeURLValue(value)
	}

	p.buf.Reset()
	if err := p.addressTmpl.Execute(&p.buf, templateParams); err != nil {
		return p.handleConfigError("failed to execute URL template",
			zapcore.ErrorLevel,
			zap.String("address", p.config.Address),
			zap.Error(err),
		)
	}
	address := p.buf.String()

	successCodes := p.config.SuccessCodes

	// Measure total request time including retries
	startTime := time.Now()

	// Set up backoff for retries
	operation := func() error {
		ctx, cancel := context.WithTimeout(p.ctx, p.config.Timeout_)
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, p.config.Method, address, http.NoBody)
		if err != nil {
			p.logger.Error("failed to create http request",
				zap.String("address", address),
				zap.String("method", p.config.Method),
				zap.Error(err),
			)
			p.requestsMetric.WithLabelValues("error").Inc()
			return backoff.Permanent(err)
		}

		// Add all params as query string parameters.
		query := req.URL.Query()
		for name, value := range params {
			query.Add(name, value)
		}
		req.URL.RawQuery = query.Encode()

		req.Header.Set("Content-Type", p.config.ContentType)

		// Add custom headers from config.
		for key, value := range p.config.Headers {
			if strings.EqualFold(key, "Host") {
				req.Host = value
				continue
			}
			req.Header.Set(key, value)
		}

		resp, err := p.client.Do(req)
		if err != nil {
			p.logger.Error("http request failed",
				zap.String("address", address),
				zap.String("method", p.config.Method),
				zap.Error(err),
			)
			p.requestsMetric.WithLabelValues("error").Inc()
			return err
		}
		defer func() {
			_ = resp.Body.Close()
		}()

		statusCode := resp.StatusCode
		if !slices.Contains(successCodes, statusCode) {
			body, readErr := p.readResponseBody(resp.Body)
			oversized := errors.Is(readErr, errResponseBodyTooLarge)
			if readErr != nil && !oversized {
				p.logger.Error("failed to read http response body",
					zap.String("address", address),
					zap.String("method", p.config.Method),
					zap.Error(readErr),
				)
				p.requestsMetric.WithLabelValues("error").Inc()
				return readErr
			}

			if oversized {
				if p.config.MaxResponseBodySizeAction == maxResponseBodySizeActionSkip {
					body = nil
				}
				if perr := p.handleOversizedResponseBody(address, readErr, zap.Int("status_code", statusCode)); perr != nil {
					return perr
				}
			}

			p.logger.Error("http request returned non-success status code",
				zap.String("address", address),
				zap.String("method", p.config.Method),
				zap.Int("status_code", statusCode),
			)
			if body != nil {
				p.logger.Debug("error response body",
					zap.Any("request", params),
					zap.ByteString("response", body),
				)
			}

			p.requestsMetric.WithLabelValues("not_success").Inc()

			err := fmt.Errorf("non-success status code: %d", statusCode)
			if oversized {
				return backoff.Permanent(err)
			}
			return err
		}

		if p.config.ResponseField != "" {
			body, err := p.readResponseBody(resp.Body)
			if err != nil && !errors.Is(err, errResponseBodyTooLarge) {
				p.logger.Error("failed to read http response body",
					zap.String("address", address),
					zap.String("method", p.config.Method),
					zap.Error(err),
				)
				p.requestsMetric.WithLabelValues("error").Inc()
				return err
			}

			if errors.Is(err, errResponseBodyTooLarge) {
				if perr := p.handleOversizedResponseBody(address, err); perr != nil {
					return perr
				}
				if p.config.MaxResponseBodySizeAction == maxResponseBodySizeActionSkip {
					p.requestsMetric.WithLabelValues("success").Inc()
					return nil
				}
			}

			// Write the response body to the configured response_field.
			event.Root.AddFieldNoAlloc(event.Root, p.config.ResponseField).MutateToBytesCopy(event.Root, body)
		} else {
			// Drain the body to allow connection reuse without allocating it.
			maxSize := int64(p.config.MaxResponseBodySize_)
			n, err := io.Copy(io.Discard, p.responseBodyReader(resp.Body))
			if err != nil {
				p.logger.Error("failed to read http response body",
					zap.String("address", address),
					zap.String("method", p.config.Method),
					zap.Error(err),
				)
				p.requestsMetric.WithLabelValues("error").Inc()
				return err
			}
			if maxSize > 0 && n > maxSize {
				err = fmt.Errorf("%w: got at least %d bytes", errResponseBodyTooLarge, n)
				if perr := p.handleOversizedResponseBody(address, err); perr != nil {
					return perr
				}
			}
		}

		p.requestsMetric.WithLabelValues("success").Inc()
		return nil
	}

	err := backoff.Retry(operation, backoff.WithContext(p.backoffStrategy, p.ctx))
	latency := time.Since(startTime)
	p.latencyMetric.Observe(latency.Seconds())

	if err != nil {
		p.logger.Error("http request failed after retries",
			zap.String("address", address),
			zap.String("method", p.config.Method),
			zap.Error(err),
		)
	}

	return pipeline.ActionPass
}

func (p *Plugin) handleConfigError(msg string, level zapcore.Level, fields ...zap.Field) pipeline.ActionResult {
	if p.config.FailOnError {
		level = zapcore.FatalLevel
	}
	p.logger.Log(level, msg, fields...)

	return pipeline.ActionDiscard
}

func (p *Plugin) newBackoffStrategy() backoff.BackOff {
	expBackoff := backoff.ExponentialBackOff{
		InitialInterval:     p.config.Retention_,
		Multiplier:          float64(p.config.RetentionExponentMultiplier),
		RandomizationFactor: 0.5,
		MaxInterval:         backoff.DefaultMaxInterval,
		MaxElapsedTime:      p.config.MaxElapsedTime_,
		Stop:                backoff.Stop,
		Clock:               backoff.SystemClock,
	}
	expBackoff.Reset()
	if p.config.Retry < 0 {
		// Negative retry means unlimited attempts; MaxElapsedTime still applies.
		return &expBackoff
	}
	return backoff.WithMaxRetries(&expBackoff, uint64(p.config.Retry))
}
