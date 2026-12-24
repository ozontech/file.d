package fd

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/bitly/go-simplejson"
	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/pipeline"
	"github.com/stretchr/testify/require"
)

// probeTestInputStartCh is read by testInputFactory when the input plugin is
// created. The input plugin blocks in Start until the channel is closed, which
// lets the test observe the HTTP probes while FileD.Start is in progress.
var probeTestInputStartCh chan struct{}

// testInputPlugin and testOutputPlugin are minimal plugins used to start a real
// pipeline without importing plugin packages: those packages import package fd
// and would cause an import cycle in an internal test.
type testInputPlugin struct {
	startCh chan struct{}
}

type testInputConfig struct{}

type testOutputPlugin struct{}

type testOutputConfig struct{}

func (p *testInputPlugin) Start(_ pipeline.AnyConfig, _ *pipeline.InputPluginParams) {
	<-p.startCh
}

func (p *testInputPlugin) Stop()                    {}
func (p *testInputPlugin) Commit(_ *pipeline.Event) {}
func (p *testInputPlugin) PassEvent(_ *pipeline.Event) bool {
	return true
}

func (p *testOutputPlugin) Start(_ pipeline.AnyConfig, _ *pipeline.OutputPluginParams) {}
func (p *testOutputPlugin) Stop()                                                      {}
func (p *testOutputPlugin) Out(_ *pipeline.Event)                                      {}

func testInputFactory() (pipeline.AnyPlugin, pipeline.AnyConfig) {
	return &testInputPlugin{startCh: probeTestInputStartCh}, &testInputConfig{}
}

func testOutputFactory() (pipeline.AnyPlugin, pipeline.AnyConfig) {
	return &testOutputPlugin{}, &testOutputConfig{}
}

// registerProbeTestPlugins registers minimal test plugins into the default registry.
// It is idempotent, so it is safe when tests run multiple times (e.g. with -count=2).
func registerProbeTestPlugins() {
	if _, err := DefaultPluginRegistry.Get(pipeline.PluginKindInput, "probe_test_input"); err != nil {
		DefaultPluginRegistry.RegisterInput(&pipeline.PluginStaticInfo{
			Type:    "probe_test_input",
			Factory: testInputFactory,
		})
	}
	if _, err := DefaultPluginRegistry.Get(pipeline.PluginKindOutput, "probe_test_output"); err != nil {
		DefaultPluginRegistry.RegisterOutput(&pipeline.PluginStaticInfo{
			Type:    "probe_test_output",
			Factory: testOutputFactory,
		})
	}
}

func TestReadyProbeBeforeAndAfterPipelinesStart(t *testing.T) {
	registerProbeTestPlugins()

	startCh := make(chan struct{})
	probeTestInputStartCh = startCh
	defer func() { probeTestInputStartCh = nil }()

	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(startCh) }) }

	addr := fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))

	c := cfg.NewConfig()
	raw, err := simplejson.NewJson([]byte(`{"input":{"type":"probe_test_input"},"output":{"type":"probe_test_output"}}`))
	require.NoError(t, err)
	c.Pipelines["probe_test"] = &cfg.PipelineConfig{Raw: raw}

	f := New(c, addr)
	started := make(chan struct{})
	t.Cleanup(func() {
		// Make sure FileD.Start can always finish before stopping, even if the
		// test fails while the input plugin is still blocked.
		unblock()
		select {
		case <-started:
		case <-time.After(5 * time.Second):
		}
		_ = f.Stop(context.Background())
	})

	// FileD.Start blocks in the input plugin Start, so run it in a goroutine.
	go func() {
		f.Start()
		close(started)
	}()

	// Wait until the HTTP server accepts connections.
	require.Eventually(t, func() bool {
		return probeStatus(t, addr, "/live") == http.StatusOK
	}, 5*time.Second, 10*time.Millisecond)

	// FileD.Start is now blocked in the input plugin and the ready flag is
	// still false, so the readiness probe must report "not ready".
	require.Equal(t, http.StatusServiceUnavailable, probeStatus(t, addr, "/ready"))
	require.Equal(t, http.StatusOK, probeStatus(t, addr, "/live"))

	// Unblock the input plugin so FileD.Start can finish starting the pipelines
	// and set the ready flag.
	unblock()
	<-started

	require.Equal(t, http.StatusOK, probeStatus(t, addr, "/ready"))
	require.Equal(t, http.StatusOK, probeStatus(t, addr, "/live"))
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func probeStatus(t *testing.T, addr, path string) int {
	t.Helper()
	resp, err := http.Get("http://" + addr + path)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	return resp.StatusCode
}
