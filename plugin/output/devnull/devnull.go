package devnull

import (
	"sync/atomic"

	"github.com/ozontech/file.d/fd"
	"github.com/ozontech/file.d/pipeline"
)

/*{ introduction
It provides an API to test pipelines and other plugins.
}*/

type Plugin struct {
	controller pipeline.OutputPluginController
	router     *pipeline.Router
	outFn      func(event *pipeline.Event)
	total      *atomic.Int64
}

type Config struct{}

func init() {
	fd.DefaultPluginRegistry.RegisterOutput(&pipeline.PluginStaticInfo{
		Type:    "devnull",
		Factory: Factory,
	})
}

func Factory() (pipeline.AnyPlugin, pipeline.AnyConfig) {
	return &Plugin{}, &Config{}
}

func (p *Plugin) Start(_ pipeline.AnyConfig, params *pipeline.OutputPluginParams) error {
	p.controller = params.Controller
	p.router = params.Router
	p.total = &atomic.Int64{}

	return nil
}

// ! fn-list
// ^ fn-list

// > It sets up a hook to make sure the test event passes successfully to output.
func (p *Plugin) SetOutFn(fn func(event *pipeline.Event)) { // *
	p.outFn = fn
}

func (p *Plugin) Stop() {
}

func (p *Plugin) Out(event *pipeline.Event) {
	if p.outFn != nil {
		p.outFn(event)
	}

	p.controller.Commit(event)
}
