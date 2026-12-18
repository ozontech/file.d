package parse_re2

import (
	"fmt"
	"regexp"

	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/fd"
	"github.com/ozontech/file.d/metric"
	"github.com/ozontech/file.d/pipeline"
	insaneJSON "github.com/ozontech/insane-json"
)

/*{ introduction
It parses string from the event field using re2 expression with named subgroups and merges the result with the event root.
}*/

type Plugin struct {
	config *Config
	re     *regexp.Regexp

	// plugin metrics
	eventNotMatchingPatternMetric *metric.Counter
}

// ! config-params
// ^ config-params
type Config struct {
	// > @3@4@5@6
	// >
	// > The event field to decode. Must be a string.
	Field  cfg.FieldSelector `json:"field" parse:"selector" required:"true"` // *
	Field_ []string

	// > @3@4@5@6
	// >
	// > Re2 expression to use for parsing.
	Re2 string `json:"re2" default:"" required:"true"` // *

	// > @3@4@5@6
	// >
	// > A prefix to add to decoded object keys.
	Prefix string `json:"prefix" default:""` // *
}

func init() {
	fd.DefaultPluginRegistry.RegisterAction(&pipeline.PluginStaticInfo{
		Type:    "parse_re2",
		Factory: factory,
	})
}

func factory() (pipeline.AnyPlugin, pipeline.AnyConfig) {
	return &Plugin{}, &Config{}
}

func (p *Plugin) Start(config pipeline.AnyConfig, params *pipeline.ActionPluginParams) error {
	p.config = config.(*Config)
	p.registerMetrics(params.MetricCtl)

	re, err := regexp.Compile(p.config.Re2)
	if err != nil {
		return fmt.Errorf("can't compile regexp: %w", err)
	}
	p.re = re

	return nil
}

func (p *Plugin) Stop() {
}

func (p *Plugin) Do(event *pipeline.Event) pipeline.ActionResult {
	jsonNode := event.Root.Dig(p.config.Field_...)
	if jsonNode == nil {
		return pipeline.ActionPass
	}

	sm := p.re.FindSubmatch(jsonNode.AsBytes())

	if len(sm) == 0 {
		p.eventNotMatchingPatternMetric.Inc()
		return pipeline.ActionPass
	}

	jsonNode.Suicide()

	root := insaneJSON.Spawn()

	fields := p.re.SubexpNames()
	var bl int
	for i := 1; i < len(fields); i++ {
		if fields[i] == "" {
			continue
		}

		bl = len(event.Buf)

		event.Buf = append(event.Buf, p.config.Prefix...)
		event.Buf = append(event.Buf, fields[i]...)

		root.AddFieldNoAlloc(root, pipeline.ByteToStringUnsafe(event.Buf[bl:len(event.Buf)])).MutateToBytes(sm[i])
	}

	pipeline.MergeToRoot(event.Root, root.Node)

	insaneJSON.Release(root)

	return pipeline.ActionPass
}

func (p *Plugin) registerMetrics(ctl *metric.Ctl) {
	p.eventNotMatchingPatternMetric = ctl.RegisterCounter("action_parse_re2_event_not_matching_pattern_total", "Total events not matching pattern")
}
