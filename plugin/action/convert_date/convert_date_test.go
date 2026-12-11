package convert_date

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/test"
	"github.com/ozontech/file.d/xtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestConvert(t *testing.T) {
	config := &Config{
		SourceFormats:          []string{"rfc3339nano", "rfc3339", "ansic", xtime.UnixTime, "nginx_errorlog"},
		FallbackSourceTimeZone: "UTC",
	}
	test.NewConfig(config, nil)

	p, input, output := test.NewPipelineMock(test.NewActionPluginStaticInfo(factory, config, pipeline.MatchModeAnd, nil, false))
	wg := &sync.WaitGroup{}
	wg.Add(3)

	outEvents := make([]string, 0, 3)
	output.SetOutFn(func(e *pipeline.Event) {
		outEvents = append(outEvents, e.Root.EncodeToString())
		wg.Done()
	})

	input.In(0, "test.log", test.NewOffset(0), []byte(`{"time":998578502}`))
	input.In(0, "test.log", test.NewOffset(0), []byte(`{"time":998578999.1346}`))
	input.In(0, "test.log", test.NewOffset(0), []byte(`{"time":"2022/02/07 13:06:14"}`))

	wg.Wait()
	p.Stop()

	assert.Equal(t, 3, len(outEvents), "wrong out events count")
	assert.Equal(t, `{"time":998578502}`, outEvents[0], "wrong out event")
	assert.Equal(t, `{"time":998578999}`, outEvents[1], "wrong out event")
	assert.Equal(t, `{"time":1644239174}`, outEvents[2], "wrong out event")
}

func TestConvertFail(t *testing.T) {
	config := &Config{
		SourceFormats: []string{"rfc3339nano", "rfc3339", "ansic"},
		RemoveOnFail:  true,
	}
	test.NewConfig(config, nil)

	p, input, output := test.NewPipelineMock(test.NewActionPluginStaticInfo(factory, config, pipeline.MatchModeAnd, nil, false))
	wg := &sync.WaitGroup{}
	wg.Add(1)

	output.SetOutFn(func(e *pipeline.Event) {
		assert.Equal(t, `{}`, e.Root.EncodeToString(), "wrong out event")
		wg.Done()
	})

	input.In(0, "test.log", test.NewOffset(0), []byte(`{"time":"XXX"}`))

	wg.Wait()
	p.Stop()
}

// TestConvertOutputIsUTC is a source×target matrix that verifies convert_date
// always renders the output in UTC. Source formats are grouped into three
// kinds: those that carry timezone info (rfc-like with an offset or Z), unix
// epoch numbers, and formats without timezone info. Target formats cover the
// same three kinds. Every input group is additionally exercised both with a
// UTC fallback and with a non-UTC fallback. Every source value encodes the
// same instant (2022-02-07T13:06:14Z), so a correct conversion must produce
// identical output per target group regardless of the source group and the
// fallback variant.
func TestConvertOutputIsUTC(t *testing.T) {
	const (
		wantRFC3339 = "2022-02-07T13:06:14Z"
		wantUnix    = 1644239174
		wantNoTZ    = "2022/02/07 13:06:14"

		// CET (+01:00) in February, so it has no DST ambiguity for our instant.
		nonUTCFallback = "Europe/Berlin"
	)

	// Source groups. Each value encodes the same instant 2022-02-07T13:06:14Z.
	// For formats without timezone info the wall clock depends on the fallback
	// zone, so those groups carry a separate value for the non-UTC fallback.
	sources := []struct {
		name          string
		sourceFormats []string
		// usesFallback marks groups whose value is interpreted using the
		// fallback zone (i.e. the format carries no timezone info).
		usesFallback bool
		// inputUTC is used with the UTC fallback.
		inputUTC string
		// inputNonUTC is used with the non-UTC fallback; equal to inputUTC for
		// timezone-aware and unix formats, whose fallback is irrelevant.
		inputNonUTC string
	}{
		{
			// rfc-like with timezone: 16:06:14+03:00 == 13:06:14Z.
			name:          "rfc_with_timezone",
			sourceFormats: []string{"rfc3339"},
			usesFallback:  false,
			inputUTC:      `{"time":"2022-02-07T16:06:14+03:00"}`,
			inputNonUTC:   `{"time":"2022-02-07T16:06:14+03:00"}`,
		},
		{
			// unix-like: epoch seconds == 13:06:14Z.
			name:          "unix",
			sourceFormats: []string{"unixtime"},
			usesFallback:  false,
			inputUTC:      `{"time":1644239174}`,
			inputNonUTC:   `{"time":1644239174}`,
		},
		{
			// without timezone: same instant read in the fallback zone. With
			// the UTC fallback it is 13:06:14, with Berlin (+01:00) it is
			// 14:06:14, both == 13:06:14Z.
			name:          "without_timezone",
			sourceFormats: []string{"nginx_errorlog"},
			usesFallback:  true,
			inputUTC:      `{"time":"2022/02/07 13:06:14"}`,
			inputNonUTC:   `{"time":"2022/02/07 14:06:14"}`,
		},
	}

	// Target groups: expected output for the shared instant, always in UTC.
	targets := []struct {
		name         string
		targetFormat string
		expected     string
	}{
		{
			// rfc-like with timezone: rendered as UTC (Z).
			name:         "rfc_with_timezone",
			targetFormat: "rfc3339",
			expected:     fmt.Sprintf(`{"time":%q}`, wantRFC3339),
		},
		{
			// unix-like: epoch seconds are timezone independent.
			name:         "unix",
			targetFormat: "unixtime",
			expected:     fmt.Sprintf(`{"time":%d}`, wantUnix),
		},
		{
			// without timezone: the printed wall clock must be the UTC one.
			name:         "without_timezone",
			targetFormat: "nginx_errorlog",
			expected:     fmt.Sprintf(`{"time":%q}`, wantNoTZ),
		},
	}

	for _, src := range sources {
		// For every input group run both a UTC fallback and an explicit
		// non-UTC fallback.
		fallbackVariants := []struct {
			name                   string
			fallbackSourceTimeZone string
			input                  string
		}{
			{
				name:                   "utc_fallback",
				fallbackSourceTimeZone: "UTC",
				input:                  src.inputUTC,
			},
			{
				name:                   "with_fallback",
				fallbackSourceTimeZone: nonUTCFallback,
				input:                  src.inputNonUTC,
			},
		}

		for _, fb := range fallbackVariants {
			for _, tgt := range targets {
				t.Run(src.name+"/"+fb.name+"/to_"+tgt.name, func(t *testing.T) {
					// The fallback is only honored by formats without timezone
					// info. When such a zone is missing from tzdata, Plugin.Start
					// silently uses UTC, which would invalidate the expectation,
					// so skip (mirroring xtime's mustLoadLocation). Cells whose
					// format carries a timezone or is unix are unaffected and
					// always run.
					if src.usesFallback && fb.fallbackSourceTimeZone != "" {
						if _, err := time.LoadLocation(fb.fallbackSourceTimeZone); err != nil {
							t.Skipf("timezone database is unavailable: %s", err)
						}
					}

					config := &Config{
						SourceFormats:          src.sourceFormats,
						TargetFormat:           tgt.targetFormat,
						FallbackSourceTimeZone: fb.fallbackSourceTimeZone,
					}
					test.NewConfig(config, nil)

					p, input, output := test.NewPipelineMock(test.NewActionPluginStaticInfo(factory, config, pipeline.MatchModeAnd, nil, false))
					wg := &sync.WaitGroup{}
					wg.Add(1)

					var outEvent string
					output.SetOutFn(func(e *pipeline.Event) {
						outEvent = e.Root.EncodeToString()
						wg.Done()
					})

					input.In(0, "test.log", test.NewOffset(0), []byte(fb.input))

					wg.Wait()
					p.Stop()

					assert.Equal(t, tgt.expected, outEvent, "output must be in UTC")
				})
			}
		}
	}
}

func TestInvalidFallbackSourceTimeZoneFallsBackToUTC(t *testing.T) {
	r := require.New(t)
	core, observed := observer.New(zapcore.WarnLevel)
	lg := zap.New(core)

	config := &Config{
		SourceFormats:          []string{"nginx_errorlog"},
		FallbackSourceTimeZone: "Invalid/Time_Zone",
		TargetFormat:           xtime.UnixTime,
	}
	test.NewConfig(config, nil)

	p := &Plugin{}
	p.Start(config, &pipeline.ActionPluginParams{
		PluginDefaultParams: pipeline.PluginDefaultParams{PipelineName: "test_pipeline"},
		Logger:              lg.Sugar(),
	})

	r.Equal(time.UTC, config.FallbackSourceTimeZone_)

	warnings := observed.FilterMessageSnippet("can't load fallback source time zone")
	r.Equal(1, warnings.Len())
}
