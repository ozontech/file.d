package http_request

import (
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/ozontech/file.d/metric"
	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/test"
	insaneJSON "github.com/ozontech/insane-json"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func startTestServer(handler http.Handler) (*http.Server, string) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(fmt.Sprintf("failed to listen: %v", err))
	}
	server := &http.Server{Handler: handler}
	go func() { _ = server.Serve(listener) }()
	return server, "http://" + listener.Addr().String()
}

// waitForServer polls urlStr with GET until it responds or timeout elapses.
func waitForServer(urlStr string) error {
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(urlStr) //nolint:gosec // test only
		if err == nil {
			resp.Body.Close()
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("server not ready within %s", time.Second)
}

// makeTestPluginParams builds action plugin params with a fresh logger and metrics registry.
func makeTestPluginParams(t *testing.T) *pipeline.ActionPluginParams {
	t.Helper()
	logger, _ := zap.NewDevelopment(zap.AddStacktrace(zapcore.FatalLevel))
	registry := prometheus.NewRegistry()
	metricCtl := metric.NewCtl("action_http_request", registry, 0, 0)
	return &pipeline.ActionPluginParams{
		PluginDefaultParams: pipeline.PluginDefaultParams{
			PipelineName:     "test",
			PipelineSettings: &pipeline.Settings{},
			MetricCtl:        metricCtl,
		},
		Logger: logger.Sugar(),
	}
}

// makeTestPlugin creates and starts a Plugin for testing against plain HTTP servers.
func makeTestPlugin(t *testing.T, config *Config) *Plugin {
	t.Helper()
	parsedConfig := test.NewConfig(config, nil)
	params := makeTestPluginParams(t)

	p := &Plugin{}
	require.NoError(t, p.Start(parsedConfig, params))
	t.Cleanup(p.Stop)

	return p
}

func makeEvent(t *testing.T, jsonStr string) *pipeline.Event {
	t.Helper()
	root, err := insaneJSON.DecodeString(jsonStr)
	require.NoError(t, err)
	return &pipeline.Event{
		Root: root,
	}
}

// ---------- Do method integration tests ----------

type countingBackOff struct {
	nextCalls int
}

func (b *countingBackOff) Reset() {}

func (b *countingBackOff) NextBackOff() time.Duration {
	b.nextCalls++
	return backoff.Stop
}
