package http_request

import (
	"net/http"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetAddrFromURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		url      string
		wantAddr string
		wantTLS  bool
		wantErr  bool
	}{
		{"https with port", "https://example.com:8443", "example.com:8443", true, false},
		{"https without port", "https://example.com", "example.com:443", true, false},
		{"http without port", "http://example.com", "example.com:80", false, false},
		{"http with port", "http://example.com:8080", "example.com:8080", false, false},
		{"with path", "https://api.example.com/v1/data", "api.example.com:443", true, false},
		{"uppercase scheme", "HTTPS://example.com", "example.com:443", true, false},
		{"ipv6 with port", "https://[::1]:8443", "[::1]:8443", true, false},
		{"ipv6 without port", "http://[::1]", "[::1]:80", false, false},
		{"invalid url", "://invalid", "", false, true},
		{"empty string", "", "", false, true},
		{"unsupported scheme", "ftp://example.com", "", false, true},
		{"missing scheme", "example.com/api", "", false, true},
		{"empty host", "http://", "", false, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, isTLS, err := getAddrFromURL(tt.url)
			if tt.wantErr {
				assert.Error(t, err)
				assert.Empty(t, addr)
				assert.False(t, isTLS)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.wantAddr, addr)
			assert.Equal(t, tt.wantTLS, isTLS)
		})
	}
}

func TestValidateTLSConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  *cfg.TLSConfig
		wantErr bool
	}{
		{name: "nil config"},
		{name: "empty config", config: &cfg.TLSConfig{}},
		{name: "cert and key", config: &cfg.TLSConfig{ClientCert: "cert.pem", ClientKey: "key.pem"}},
		{name: "cert without key", config: &cfg.TLSConfig{ClientCert: "cert.pem"}, wantErr: true},
		{name: "key without cert", config: &cfg.TLSConfig{ClientKey: "key.pem"}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateTLSConfig(tt.config)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidateRetryConfig(t *testing.T) {
	t.Parallel()

	configWith := func(mutate func(*Config)) *Config {
		c := &Config{
			Retry:                       10,
			Timeout_:                    time.Second,
			Retention_:                  time.Millisecond,
			RetentionExponentMultiplier: 2,
			MaxElapsedTime_:             time.Minute,
		}
		mutate(c)
		return c
	}

	tests := []struct {
		name    string
		config  *Config
		wantErr bool
	}{
		{name: "defaults", config: configWith(func(*Config) {})},
		{name: "zero retry", config: configWith(func(c *Config) { c.Retry = 0 })},
		{name: "negative retry", config: configWith(func(c *Config) { c.Retry = -1 })},
		{name: "zero max elapsed time", config: configWith(func(c *Config) { c.MaxElapsedTime_ = 0 })},
		{name: "negative max elapsed time", config: configWith(func(c *Config) { c.MaxElapsedTime_ = -time.Second }), wantErr: true},
		{name: "zero timeout", config: configWith(func(c *Config) { c.Timeout_ = 0 }), wantErr: true},
		{name: "negative timeout", config: configWith(func(c *Config) { c.Timeout_ = -time.Second }), wantErr: true},
		{name: "zero retention", config: configWith(func(c *Config) { c.Retention_ = 0 }), wantErr: true},
		{name: "negative retention", config: configWith(func(c *Config) { c.Retention_ = -time.Millisecond }), wantErr: true},
		{name: "zero multiplier", config: configWith(func(c *Config) { c.RetentionExponentMultiplier = 0 }), wantErr: true},
		{name: "negative multiplier", config: configWith(func(c *Config) { c.RetentionExponentMultiplier = -2 }), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateRetryConfig(tt.config)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidateSuccessCodes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		codes   []int
		wantErr bool
	}{
		{name: "default", codes: []int{200}},
		{name: "multiple codes", codes: []int{200, 201, 204}},
		{name: "non-standard but known code", codes: []int{418}},
		{name: "nil", codes: nil, wantErr: true},
		{name: "empty", codes: []int{}, wantErr: true},
		{name: "unknown code", codes: []int{200, 999}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSuccessCodes(tt.codes)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestNewBackoffStrategyUnlimitedRetries(t *testing.T) {
	t.Parallel()

	p := &Plugin{config: &Config{
		Retry:                       -1,
		Retention_:                  time.Millisecond,
		RetentionExponentMultiplier: 2,
		MaxElapsedTime_:             0,
	}}

	b := p.newBackoffStrategy()
	b.Reset()
	for i := 0; i < 1000; i++ {
		require.NotEqual(t, backoff.Stop, b.NextBackOff())
	}
}

func TestValidateForceHTTP2(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		forceHTTP2 bool
		isTLS      bool
		wantErr    bool
	}{
		{name: "disabled with http", forceHTTP2: false, isTLS: false},
		{name: "disabled with https", forceHTTP2: false, isTLS: true},
		{name: "enabled with https", forceHTTP2: true, isTLS: true},
		{name: "enabled with http", forceHTTP2: true, isTLS: false, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateForceHTTP2(tt.forceHTTP2, tt.isTLS)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestNewHTTPClient(t *testing.T) {
	t.Parallel()

	http1Client := newHTTPClient(false, nil)
	http1Transport := http1Client.Transport.(*http.Transport)
	assert.False(t, http1Transport.ForceAttemptHTTP2)
	assert.NotNil(t, http1Transport.TLSNextProto)
	assert.Empty(t, http1Transport.TLSNextProto)
	assert.Equal(t, defaultIdleConnTimeout, http1Transport.IdleConnTimeout)

	http2Client := newHTTPClient(true, nil)
	http2Transport := http2Client.Transport.(*http.Transport)
	assert.True(t, http2Transport.ForceAttemptHTTP2)
	assert.Nil(t, http2Transport.TLSNextProto)
	assert.Equal(t, defaultIdleConnTimeout, http2Transport.IdleConnTimeout)
}

func TestConfigDefaults(t *testing.T) {
	c := &Config{}
	err := cfg.SetDefaultValues(c)
	require.NoError(t, err)

	assert.Equal(t, "POST", c.Method)
	assert.Equal(t, "5s", string(c.Timeout))
	assert.Equal(t, "application/json", c.ContentType)
	assert.Equal(t, "10 MiB", c.MaxResponseBodySize)
	assert.Equal(t, false, c.ForceHTTP2)
	assert.Equal(t, 10, c.Retry)
	assert.Equal(t, "50ms", string(c.Retention))
	assert.Equal(t, 2, c.RetentionExponentMultiplier)
	assert.Equal(t, "1m", string(c.MaxElapsedTime))
	assert.Equal(t, []int{200}, c.SuccessCodes)
	assert.Equal(t, maxResponseBodySizeActionFail, c.MaxResponseBodySizeAction)
}

func TestConfigParsing(t *testing.T) {
	c := &Config{
		Address:        "https://example.com/api",
		Method:         "PATCH",
		ContentType:    "application/xml",
		SuccessCodes:   []int{200, 204},
		Timeout:        cfg.Duration("10s"),
		Retention:      cfg.Duration("100ms"),
		MaxElapsedTime: cfg.Duration("30s"),
	}

	parsed := test.NewConfig(c, nil)
	require.NotNil(t, parsed)

	pcfg := parsed.(*Config)
	assert.Equal(t, "PATCH", pcfg.Method)
	assert.Equal(t, 10*time.Second, pcfg.Timeout_)
	assert.Equal(t, 100*time.Millisecond, pcfg.Retention_)
	assert.Equal(t, 30*time.Second, pcfg.MaxElapsedTime_)
	assert.Equal(t, []int{200, 204}, pcfg.SuccessCodes)
	assert.Equal(t, "application/xml", pcfg.ContentType)
}

func TestConfigParsingTLS(t *testing.T) {
	c := &Config{
		Address: "https://example.com",
		TLS: cfg.TLSConfig{
			CACert:     "ca.pem",
			ClientCert: "cert.pem",
			ClientKey:  "key.pem",
			Insecure:   true,
		},
	}

	parsed := test.NewConfig(c, nil)
	require.NotNil(t, parsed)

	pcfg := parsed.(*Config)
	assert.Equal(t, "ca.pem", pcfg.TLS.CACert)
	assert.Equal(t, "cert.pem", pcfg.TLS.ClientCert)
	assert.Equal(t, "key.pem", pcfg.TLS.ClientKey)
	assert.True(t, pcfg.TLS.Insecure)
}

func TestFactory(t *testing.T) {
	plugin, config := factory()
	assert.NotNil(t, plugin)
	assert.NotNil(t, config)

	_, ok := plugin.(*Plugin)
	assert.True(t, ok)

	_, ok = config.(*Config)
	assert.True(t, ok)
}

func TestPlugin_Stop(t *testing.T) {
	p := &Plugin{}
	// Stop should not panic
	p.Stop()
}

func TestPlugin_StartValidationErrors(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
	}{
		{name: "unsupported scheme", config: &Config{Address: "ftp://example.com"}},
		{name: "missing required template param", config: &Config{Address: "http://example.com/{{ .id }}"}},
		{name: "invalid address template", config: &Config{Address: "http://example.com/{{ .id "}},
		{name: "unknown success code", config: &Config{Address: "http://example.com", SuccessCodes: []int{999}}},
		{name: "force http2 over http", config: &Config{Address: "http://example.com", ForceHTTP2: true}},
		{name: "empty param selector", config: &Config{Address: "http://example.com", Params: map[string]string{"id": ""}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parsedConfig := test.NewConfig(tt.config, nil)
			params := makeTestPluginParams(t)

			p := &Plugin{}
			// Start must return an error instead of panicking or exiting.
			require.Error(t, p.Start(parsedConfig, params))
			p.Stop()
		})
	}
}
