package pipeline

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ozontech/file.d/decoder"
	"github.com/ozontech/file.d/pipeline/metadata"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.uber.org/zap"
)

// Can't use fake plugin here dye cycle import
type TestInputPlugin struct{}

func (p *TestInputPlugin) Start(_ AnyConfig, _ *InputPluginParams) error { return nil }
func (p *TestInputPlugin) Stop()                                         {}
func (p *TestInputPlugin) Commit(_ *Event)                               {}
func (p *TestInputPlugin) PassEvent(_ *Event) bool {
	return true
}

func TestPipelineStreamEvent(t *testing.T) {
	settings := &Settings{
		Capacity: 5,
		Decoder:  "json",
		Metric: &MetricSettings{
			HoldDuration:        DefaultMetricHoldDuration,
			MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
		},
	}
	p, err := New("test", settings, prometheus.NewRegistry(), zap.NewNop())
	require.NoError(t, err)

	streamID := StreamID(123123)
	procs := int32(7)
	p.procCount = &atomic.Int32{}
	p.procCount.Store(procs)
	p.input = &TestInputPlugin{}
	event := newEvent()
	event.SourceID = SourceID(streamID)
	event.streamName = DefaultStreamName
	event.SeqID = 123456789

	p.streamEvent(event)

	assert.Equal(t, event, p.streamer.getStream(streamID, DefaultStreamName).first)

	p.UseSpread()
	p.streamEvent(event)

	expectedStreamID := StreamID(event.SeqID % uint64(procs))

	assert.Equal(t, event, p.streamer.getStream(expectedStreamID, DefaultStreamName).first)
}

func TestCheckInputBytes(t *testing.T) {
	cases := []struct {
		name             string
		pipelineSettings *Settings
		input            []byte
		want             []byte
		wantCutoff       bool
		wantOk           bool
	}{
		{
			name: "empty_input",
			pipelineSettings: &Settings{
				Capacity: 5,
				Decoder:  "raw",
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
			},
			input:  []byte(""),
			wantOk: false,
		},
		{
			name: "only_newline",
			pipelineSettings: &Settings{
				Capacity: 5,
				Decoder:  "raw",
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
			},
			input:  []byte("\n"),
			wantOk: false,
		},
		{
			name: "too_long_input",
			pipelineSettings: &Settings{
				Capacity:     5,
				Decoder:      "raw",
				MaxEventSize: 1,
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
			},
			input:  []byte("i'm longer than 1 byte"),
			wantOk: false,
		},
		{
			name: "no_cutoff",
			pipelineSettings: &Settings{
				Capacity: 5,
				Decoder:  "raw",
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
				MaxEventSize:       20,
				CutOffEventByLimit: true,
			},
			input:  []byte("some loooooooog"),
			want:   []byte("some loooooooog"),
			wantOk: true,
		},
		{
			name: "cutoff_no_newline",
			pipelineSettings: &Settings{
				Capacity: 5,
				Decoder:  "raw",
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
				MaxEventSize:       10,
				CutOffEventByLimit: true,
			},
			input:      []byte("some loooooooog"),
			want:       []byte("some loooo"),
			wantCutoff: true,
			wantOk:     true,
		},
		{
			name: "cutoff_newline",
			pipelineSettings: &Settings{
				Capacity: 5,
				Decoder:  "raw",
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
				MaxEventSize:       10,
				CutOffEventByLimit: true,
			},
			input:      []byte("some loooooooog\n"),
			want:       []byte("some loooo\n"),
			wantCutoff: true,
			wantOk:     true,
		},
	}

	for _, tCase := range cases {
		t.Run(tCase.name, func(t *testing.T) {
			t.Parallel()

			pipe, err := New("test_pipeline", tCase.pipelineSettings, prometheus.NewRegistry(), zap.NewNop())
			require.NoError(t, err)

			data, cutoff, ok := pipe.checkInputBytes(tCase.input, "test", nil)

			assert.Equal(t, tCase.wantCutoff, cutoff)
			assert.Equal(t, tCase.wantOk, ok)
			if !tCase.wantOk {
				return
			}
			assert.Equal(t, tCase.want, data)
		})
	}
}

func TestCheckInputBytesMetric(t *testing.T) {
	cases := []struct {
		name             string
		pipelineSettings *Settings
		sourceName       string
		meta             metadata.MetaData
		want             map[string]float64
	}{
		{
			name: "from_source1",
			pipelineSettings: &Settings{
				Capacity:     5,
				Decoder:      "raw",
				MaxEventSize: 1,
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
			},
			sourceName: "test-source",
			meta: metadata.MetaData{
				"some-key": "some-value",
			},
			want: map[string]float64{
				"test-source": 1,
				"some-value":  0,
			},
		},
		{
			name: "from_source2",
			pipelineSettings: &Settings{
				Capacity:            5,
				Decoder:             "raw",
				MaxEventSize:        1,
				SourceNameMetaField: "test",
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
			},
			sourceName: "test-source",
			meta: metadata.MetaData{
				"some-key": "some-value",
			},
			want: map[string]float64{
				"test-source": 1,
				"some-value":  0,
			},
		},
		{
			name: "from_meta",
			pipelineSettings: &Settings{
				Capacity:            5,
				Decoder:             "raw",
				MaxEventSize:        1,
				SourceNameMetaField: "test",
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
			},
			sourceName: "test-source",
			meta: metadata.MetaData{
				"test": "some-value",
			},
			want: map[string]float64{
				"test-source": 0,
				"some-value":  1,
			},
		},
	}

	for _, tCase := range cases {
		t.Run(tCase.name, func(t *testing.T) {
			t.Parallel()

			pipe, err := New("test_pipeline", tCase.pipelineSettings, prometheus.NewRegistry(), zap.NewNop())
			require.NoError(t, err)

			pipe.checkInputBytes([]byte("some log"), tCase.sourceName, tCase.meta)

			for k, v := range tCase.want {
				require.Equal(t, v, pipe.maxEventSizeExceededMetric.WithLabelValues(k).ToFloat64())
			}
		})
	}
}

func TestSuggestDecoder(t *testing.T) {
	tCases := []struct {
		name         string
		settings     *Settings
		suggestType  decoder.Type
		expectedType decoder.Type
	}{
		{
			name: "first non-no suggestion wins when decoder is auto",
			settings: &Settings{
				Decoder: "auto",
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
			},
			suggestType:  decoder.CRI,
			expectedType: decoder.CRI,
		},
		{
			name: "suggestion ignored when decoder is not auto",
			settings: &Settings{
				Decoder: "json",
				Metric: &MetricSettings{
					HoldDuration:        DefaultMetricHoldDuration,
					MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
				},
			},
			suggestType:  decoder.CRI,
			expectedType: decoder.JSON,
		},
	}

	for _, tCase := range tCases {
		t.Run(tCase.name, func(t *testing.T) {
			t.Parallel()

			p, err := New("file_d", tCase.settings, prometheus.NewPedanticRegistry(), zap.NewNop())
			require.NoError(t, err)
			p.SuggestDecoder(tCase.suggestType)
			require.Equal(t, tCase.expectedType, p.decoderType)
		})
	}
}

type failStartActionPlugin struct{}

func (p *failStartActionPlugin) Start(_ AnyConfig, _ *ActionPluginParams) error {
	return errors.New("start boom")
}

func (p *failStartActionPlugin) Stop() {}

func (p *failStartActionPlugin) Do(_ *Event) ActionResult {
	return ActionPass
}

type criticalErrorSpy struct {
	mu  sync.Mutex
	err error
}

func (s *criticalErrorSpy) OnCriticalError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil {
		s.err = err
	}
}

func (s *criticalErrorSpy) Error() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func TestExpandProcsStartErrorCallsOnCriticalError(t *testing.T) {
	t.Parallel()

	p, err := New("test", &Settings{
		Capacity: 5,
		Decoder:  "json",
		Metric: &MetricSettings{
			HoldDuration:        DefaultMetricHoldDuration,
			MaxLabelValueLength: DefaultMetricMaxLabelValueLength,
		},
	}, prometheus.NewRegistry(), zap.NewNop())
	require.NoError(t, err)

	spy := &criticalErrorSpy{}
	p.SetCriticalErrorHandler(spy)

	p.actionInfos = []*ActionPluginStaticInfo{
		{
			PluginStaticInfo: &PluginStaticInfo{
				Type:    "fail_start",
				Factory: func() (AnyPlugin, AnyConfig) { return &failStartActionPlugin{}, nil },
			},
		},
	}

	p.procCount = &atomic.Int32{}
	p.procCount.Store(1)
	p.activeProcs = &atomic.Int32{}
	p.Procs = []*processor{p.newProc(0)}

	p.expandProcs()

	require.Error(t, spy.Error())
	require.Contains(t, spy.Error().Error(), "failed to start processor #1")
	require.True(t, p.shouldStop.Load())
	require.Equal(t, int32(1), p.procCount.Load())
}
