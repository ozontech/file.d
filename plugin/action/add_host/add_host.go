package add_host

import (
	"fmt"
	"os"

	"github.com/ozontech/file.d/fd"
	"github.com/ozontech/file.d/pipeline"
)

/*{ introduction
It adds field containing hostname to an event.
}*/

type Plugin struct {
	hostname string
	config   *Config
}

// ! config-params
// ^ config-params
type Config struct {
	// > @3@4@5@6
	// >
	// > The event field to which put the hostname. Must be a string.
	Field string `json:"field" default:"host" required:"true"` // *
}

func init() {
	fd.DefaultPluginRegistry.RegisterAction(&pipeline.PluginStaticInfo{
		Type:    "add_host",
		Factory: factory,
	})
}

func factory() (pipeline.AnyPlugin, pipeline.AnyConfig) {
	return &Plugin{}, &Config{}
}

func (p *Plugin) Start(config pipeline.AnyConfig, _ *pipeline.ActionPluginParams) error {
	p.config = config.(*Config)

	hostname, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("can't get hostname: %w", err)
	}
	p.hostname = hostname

	return nil
}

func (p *Plugin) Stop() {
}

func (p *Plugin) Do(event *pipeline.Event) pipeline.ActionResult {
	event.Root.AddFieldNoAlloc(event.Root, p.config.Field).MutateToString(p.hostname)
	return pipeline.ActionPass
}
