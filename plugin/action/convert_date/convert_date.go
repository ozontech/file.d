package convert_date

import (
	"time"

	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/fd"
	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/xtime"
)

/*{ introduction
It converts field date/time data to different format.
}*/

type Plugin struct {
	config *Config
}

// ! config-params
// ^ config-params
type Config struct {
	// > @3@4@5@6
	// >
	// > The event field name which contains date information.
	Field  cfg.FieldSelector `json:"field" parse:"selector" required:"false" default:"time"` // *
	Field_ []string

	// > @3@4@5@6
	// >
	// > List of date formats to parse a field. Can be specified as a datetime layout in Go [time.Parse](https://pkg.go.dev/time#Parse) format or by alias.
	// > List of available datetime format aliases can be found [here](/pipeline/README.md#datetime-parse-formats).
	SourceFormats  []string `json:"source_formats" default:"rfc3339nano,rfc3339"` // *
	SourceFormats_ []string

	// > @3@4@5@6
	// >
	// > Fallback timezone for source formats that don't support timezone. Applied only when a parsed format carries no timezone info.
	// > Example with `UTC`: input `2022/02/07 13:06:14` → output `2022-02-07T13:06:14Z`.
	// > Example with `Europe/Berlin`: input `2022/02/07 14:06:14` → output `2022-02-07T13:06:14Z` (same instant).
	// >
	// > The value is resolved with Go's [time.LoadLocation](https://pkg.go.dev/time#LoadLocation):
	// > * `Local` (the default) is the process local zone. It's determined at startup from the `TZ` environment variable or the system local timezone (`/etc/localtime` on Linux), and falls back to `UTC` when neither is configured.
	// > * Any other value must be a valid name from the [IANA time zone database](https://en.wikipedia.org/wiki/List_of_tz_database_time_zones) (e.g. `Europe/Berlin`), resolved from the built-in timezone dictionary.
	// >
	// > The standard file.d binary embeds the IANA timezone database via [time/tzdata](https://pkg.go.dev/time/tzdata), so named zones resolve even when the host has no tzdata installed. `Local` is not part of that embedded database and always comes from the OS environment.
	// >
	// > In a Docker container the default `Local` may silently become `UTC`: minimal images (`scratch`, `alpine`) have no `/etc/localtime` and no `TZ` variable, so Go falls back to `UTC`. To pin the behavior, set the `TZ` environment variable, mount `/etc/localtime`, or set `fallback_source_time_zone` to an explicit IANA name. If the configured value can't be resolved at all (e.g. a custom build without `time/tzdata` running in a container without system tzdata), the plugin logs a warning and falls back to `UTC`.
	FallbackSourceTimeZone  string `json:"fallback_source_time_zone" default:"Local"` // *
	FallbackSourceTimeZone_ *time.Location

	// > @3@4@5@6
	// >
	// > Date format to convert to. Can be specified as a datetime layout in Go [time.Parse](https://pkg.go.dev/time#Parse) format or by alias.
	// > List of available datetime format aliases can be found [here](/pipeline/README.md#datetime-parse-formats).
	// > Output will be always in UTC time zone.
	TargetFormat  string `json:"target_format" default:"unixtime"` // *
	TargetFormat_ string

	// > @3@4@5@6
	// >
	// > Remove field if conversion fails.
	RemoveOnFail bool `json:"remove_on_fail" default:"false"` // *
}

func init() {
	fd.DefaultPluginRegistry.RegisterAction(&pipeline.PluginStaticInfo{
		Type:    "convert_date",
		Factory: factory,
	})
}

func factory() (pipeline.AnyPlugin, pipeline.AnyConfig) {
	return &Plugin{}, &Config{}
}

func (p *Plugin) Start(config pipeline.AnyConfig, params *pipeline.ActionPluginParams) error {
	p.config = config.(*Config)

	for _, formatName := range p.config.SourceFormats {
		format, err := xtime.ParseFormatName(formatName)
		if err != nil {
			params.Logger.Debugf("can't parse source format %q, using it as-is: %s", formatName, err.Error())
			format = formatName
		}
		p.config.SourceFormats_ = append(p.config.SourceFormats_, format)
	}

	fallbackSourceTimeZone, err := time.LoadLocation(p.config.FallbackSourceTimeZone)
	if err != nil {
		params.Logger.Warnf("can't load fallback source time zone %q, falling back to UTC: %s", p.config.FallbackSourceTimeZone, err.Error())
		fallbackSourceTimeZone = time.UTC
	}

	p.config.FallbackSourceTimeZone_ = fallbackSourceTimeZone

	format, err := xtime.ParseFormatName(p.config.TargetFormat)
	if err != nil {
		params.Logger.Debugf("can't parse target format %q, using it as-is: %s", p.config.TargetFormat, err.Error())
		format = p.config.TargetFormat
	}

	p.config.TargetFormat_ = format

	return nil
}

func (p *Plugin) Stop() {
}

func (p *Plugin) Do(event *pipeline.Event) pipeline.ActionResult {
	dateNode := event.Root.Dig(p.config.Field_...)
	if dateNode == nil {
		return pipeline.ActionPass
	}
	isValidType := dateNode.IsString() || dateNode.IsNumber()
	if isValidType {
		date := dateNode.AsString()
		for _, format := range p.config.SourceFormats_ {
			t, err := xtime.ParseTimeWithFallbackLocation(format, date, p.config.FallbackSourceTimeZone_)
			if err == nil {
				switch p.config.TargetFormat_ {
				case xtime.UnixTime:
					dateNode.MutateToInt(int(t.Unix()))
				case xtime.UnixTimeMilli:
					dateNode.MutateToInt(int(t.UnixMilli()))
				case xtime.UnixTimeMicro:
					dateNode.MutateToInt(int(t.UnixMicro()))
				case xtime.UnixTimeNano:
					dateNode.MutateToInt(int(t.UnixNano()))
				default:
					dateNode.MutateToString(t.In(time.UTC).Format(p.config.TargetFormat_))
				}

				return pipeline.ActionPass // successful conversion
			}
		}
	}

	// failed conversion
	if p.config.RemoveOnFail {
		dateNode.Suicide()
	}

	return pipeline.ActionPass
}
