//go:build linux

package dmesg

import (
	"fmt"
	"time"

	"github.com/euank/go-kmsg-parser/v3/kmsgparser"
	"github.com/ozontech/file.d/fd"
	"github.com/ozontech/file.d/metric"
	"github.com/ozontech/file.d/offset"
	"github.com/ozontech/file.d/pipeline"
	insaneJSON "github.com/ozontech/insane-json"
	"go.uber.org/zap"
)

/*{ introduction
It reads kernel events from /dev/kmsg
}*/

type Plugin struct {
	config     *Config
	state      *state
	controller pipeline.InputPluginController
	parser     kmsgparser.Parser
	logger     *zap.SugaredLogger

	criticalErrorHandler pipeline.CriticalErrorHandler

	// plugin metrics
	offsetErrorsMetric *metric.Counter
}

// ! config-params
// ^ config-params
type Config struct {
	// > @3@4@5@6
	// >
	// > The filename to store offsets of processed messages.
	// > > It's a `json` file. You can modify it manually.
	OffsetsFile string `json:"offsets_file" required:"true"` // *
}

type state struct {
	TS int64 `json:"ts"`
}

func init() {
	fd.DefaultPluginRegistry.RegisterInput(&pipeline.PluginStaticInfo{
		Type:    "dmesg",
		Factory: Factory,
	})
}

func Factory() (pipeline.AnyPlugin, pipeline.AnyConfig) {
	return &Plugin{}, &Config{}
}

func (p *Plugin) Start(config pipeline.AnyConfig, params *pipeline.InputPluginParams) error {
	p.logger = params.Logger
	p.config = config.(*Config)
	p.controller = params.Controller
	p.criticalErrorHandler = params.CriticalErrorHandler
	p.registerMetrics(params.MetricCtl)

	p.state = &state{}
	if err := offset.LoadYAML(p.config.OffsetsFile, p.state); err != nil {
		p.offsetErrorsMetric.Inc()
		p.logger.Errorf("can't load offset file: %s", err.Error())
	}

	parser, err := kmsgparser.NewParser()
	if err != nil {
		return fmt.Errorf("can't create kmsg parser: %w", err)
	}

	p.parser = parser

	go p.read()

	return nil
}

func (p *Plugin) registerMetrics(ctl *metric.Ctl) {
	p.offsetErrorsMetric = ctl.RegisterCounter("input_dmesg_offset_errors_total", "Number of errors occurred when saving/loading offset")
}

func (p *Plugin) read() {
	root := insaneJSON.Spawn()
	defer insaneJSON.Release(root)

	messages := make(chan kmsgparser.Message, 1)

	go func() {
		err := p.parser.Parse(messages)
		if err != nil {
			p.criticalErrorHandler.OnCriticalError(fmt.Errorf("parsing error occurred: %w", err))
		}
	}()

	out := make([]byte, 0)
	for m := range messages {
		ts := m.Timestamp.UnixNano()
		if ts <= p.state.TS {
			continue
		}

		level := "debug"
		switch m.Priority {
		case 0, 1, 2, 3:
			level = "error"
		case 4, 5:
			level = "warn"
		case 6:
			level = "info"
		}

		root.AddFieldNoAlloc(root, "level").MutateToString(level)
		root.AddFieldNoAlloc(root, "ts").MutateToString(m.Timestamp.Format(time.RFC3339))
		root.AddFieldNoAlloc(root, "priority").MutateToInt(m.Priority)
		root.AddFieldNoAlloc(root, "sequence_number").MutateToInt(m.SequenceNumber)
		root.AddFieldNoAlloc(root, "message").MutateToString(m.Message)

		out = root.Encode(out[:0])

		p.controller.In(0, "dmesg", pipeline.NewOffsets(ts, nil), out, false, nil)
	}
}

func (p *Plugin) Stop() {
	if p.parser == nil {
		return
	}

	if err := p.parser.Close(); err != nil {
		p.logger.Error("can't close parser: %s", err.Error())
	}
}

func (p *Plugin) Commit(event *pipeline.Event) {
	p.state.TS = event.Offset

	if err := offset.SaveYAML(p.config.OffsetsFile, p.state); err != nil {
		p.offsetErrorsMetric.Inc()
		p.logger.Errorf("can't save offset file: %s", err.Error())
	}
}

// PassEvent decides pass or discard event.
func (p *Plugin) PassEvent(event *pipeline.Event) bool {
	return true
}
