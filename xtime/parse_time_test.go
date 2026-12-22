package xtime

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseTime(t *testing.T) {
	testTime := time.Now()
	tests := []struct {
		name   string
		format string
		value  string
		want   int64
	}{
		{
			name:   "unixtime_ok",
			format: "unixtime",
			value:  strconv.FormatInt(testTime.Unix(), 10),
			want:   testTime.Unix() * 1e9,
		},
		{
			name:   "unixtimemilli_ok",
			format: "unixtimemilli",
			value:  strconv.FormatInt(testTime.UnixMilli(), 10),
			want:   testTime.UnixMilli() * 1e6,
		},
		{
			name:   "unixtimemicro_ok",
			format: "unixtimemicro",
			value:  strconv.FormatInt(testTime.UnixMicro(), 10),
			want:   testTime.UnixMicro() * 1e3,
		},
		{
			name:   "unixtimenano_ok",
			format: "unixtimenano",
			value:  strconv.FormatInt(testTime.UnixNano(), 10),
			want:   testTime.UnixNano(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := ParseTime(tt.format, tt.value)
			require.NoError(t, err, "must be no error")
			require.Equal(t, tt.want, got.UnixNano())
		})
	}
}

// mustLoadLocation loads a named location and skips the test if the
// timezone database is unavailable (e.g. a scratch container without tzdata).
func mustLoadLocation(t *testing.T, name string) *time.Location {
	t.Helper()

	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Skipf("timezone database is unavailable: %s", err)
	}

	return loc
}

func TestParseTimeWithFallbackLocation(t *testing.T) {
	// layout without any timezone info, the same as the nginx_errorlog alias
	const layoutWithoutZone = "2006/01/02 15:04:05"

	var (
		berlin = time.FixedZone("CET", 1*60*60)
		jst    = time.FixedZone("JST", 9*60*60)
		// fabricated zones keep the table independent of the tzdata version
		offsetPlus0530 = time.FixedZone("", 5*60*60+30*60)
		berlinIANA     = mustLoadLocation(t, "Europe/Berlin")
		// convert_date resolves the config value with time.LoadLocation,
		// and the value "Local" must give the process local zone
		localFromConfig = mustLoadLocation(t, "Local")
	)

	tests := []struct {
		name   string
		format string
		value  string
		// fallback is passed to ParseTimeWithFallbackLocation;
		// nil means ParseTime is called, which must behave as time.Parse
		fallback     *time.Location
		want         time.Time
		wantLocation *time.Location
		wantZoneName string
		wantErr      bool
	}{
		// fallback is applied only to formats without timezone info
		{
			name:         "fallback_utc",
			format:       layoutWithoutZone,
			value:        "2023/11/14 22:13:20",
			fallback:     time.UTC,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, time.UTC),
			wantLocation: time.UTC,
		},
		{
			name:         "fallback_fixed_zone_plus_1",
			format:       layoutWithoutZone,
			value:        "2023/11/14 22:13:20",
			fallback:     berlin,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, berlin),
			wantLocation: berlin,
		},
		{
			// the same wall clock must give another instant for another fallback
			name:         "fallback_fixed_zone_plus_9",
			format:       layoutWithoutZone,
			value:        "2023/11/14 22:13:20",
			fallback:     jst,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, jst),
			wantLocation: jst,
		},
		{
			name:         "fallback_iana_zone",
			format:       layoutWithoutZone,
			value:        "2023/11/14 22:13:20",
			fallback:     berlinIANA,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, berlinIANA),
			wantLocation: berlinIANA,
		},
		{
			// the expected instant is built with the same Local zone,
			// so the case is deterministic on any process timezone
			name:         "fallback_local_zone",
			format:       layoutWithoutZone,
			value:        "2023/11/14 22:13:20",
			fallback:     time.Local,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, time.Local),
			wantLocation: time.Local,
		},
		{
			name:         "fallback_config_value_local",
			format:       layoutWithoutZone,
			value:        "2023/11/14 22:13:20",
			fallback:     localFromConfig,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, localFromConfig),
			wantLocation: time.Local,
		},
		{
			name:         "fallback_keeps_subsecond_precision",
			format:       time.StampMilli,
			value:        "Nov 14 22:13:20.123",
			fallback:     berlin,
			want:         time.Date(0, 11, 14, 22, 13, 20, 123*int(time.Millisecond), berlin),
			wantLocation: berlin,
		},
		{
			// nil fallback must behave as ParseTime: zone-less value is parsed as UTC
			name:         "nil_fallback_parses_as_utc",
			format:       layoutWithoutZone,
			value:        "2023/11/14 22:13:20",
			fallback:     nil,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, time.UTC),
			wantLocation: time.UTC,
		},
		// timezone from the value has a priority over the fallback
		{
			name:     "value_offset_wins_over_fallback",
			format:   time.RFC3339,
			value:    "2023-11-14T22:13:20+05:30",
			fallback: berlin,
			want:     time.Date(2023, 11, 14, 22, 13, 20, 0, offsetPlus0530),
		},
		{
			name:         "value_zulu_wins_over_fallback",
			format:       time.RFC3339,
			value:        "2023-11-14T22:13:20Z",
			fallback:     berlin,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, time.UTC),
			wantLocation: time.UTC,
		},
		{
			name:     "value_offset_and_nanoseconds_win_over_fallback",
			format:   time.RFC3339Nano,
			value:    "2023-11-14T22:13:20.123456789+03:00",
			fallback: jst,
			want:     time.Date(2023, 11, 14, 22, 13, 20, 123456789, time.FixedZone("", 3*60*60)),
		},
		// zone abbreviations are resolved through the fallback location
		{
			name:         "known_abbreviation_resolved_in_fallback",
			format:       time.RFC1123,
			value:        "Tue, 14 Nov 2023 22:13:20 CET",
			fallback:     berlin,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, berlin),
			wantLocation: berlin,
		},
		{
			// unknown abbreviation is silently parsed as a zero offset zone
			name:         "unknown_abbreviation_gets_zero_offset",
			format:       time.RFC1123,
			value:        "Tue, 14 Nov 2023 22:13:20 MSK",
			fallback:     berlin,
			want:         time.Date(2023, 11, 14, 22, 13, 20, 0, time.UTC),
			wantZoneName: "MSK",
		},
		// unix formats carry no timezone info, so the fallback is ignored
		{
			name:     "unixtime_ignores_fallback_utc",
			format:   UnixTime,
			value:    "1700000000",
			fallback: time.UTC,
			want:     time.Unix(1700000000, 0),
		},
		{
			name:     "unixtime_ignores_fallback_tokyo",
			format:   UnixTime,
			value:    "1700000000",
			fallback: jst,
			want:     time.Unix(1700000000, 0),
		},
		{
			name:     "unixtimemilli_ignores_fallback",
			format:   UnixTimeMilli,
			value:    "1700000000123",
			fallback: jst,
			want:     time.Unix(1700000000, 123*int64(time.Millisecond)),
		},
		{
			name:     "unixtimemicro_ignores_fallback",
			format:   UnixTimeMicro,
			value:    "1700000000123456",
			fallback: jst,
			want:     time.Unix(1700000000, 123456*int64(time.Microsecond)),
		},
		{
			name:     "unixtimenano_float_ignores_fallback",
			format:   UnixTimeNano,
			value:    "1700000000.123456789",
			fallback: jst,
			want:     time.Unix(1700000000, 123456789),
		},
		// errors
		{
			name:     "invalid_date",
			format:   "2006-01-02",
			value:    "2023-13-45",
			fallback: time.UTC,
			wantErr:  true,
		},
		{
			// aliases must be resolved with ParseFormatName before parsing
			name:     "layout_alias_is_not_a_layout",
			format:   "rfc3339",
			value:    "2023-11-14T22:13:20Z",
			fallback: time.UTC,
			wantErr:  true,
		},
		{
			name:     "value_does_not_match_layout",
			format:   layoutWithoutZone,
			value:    "14 Nov 2023",
			fallback: time.UTC,
			wantErr:  true,
		},
		{
			name:     "unix_value_is_not_a_number",
			format:   UnixTime,
			value:    "abc",
			fallback: time.UTC,
			wantErr:  true,
		},
		{
			name:     "unix_value_is_empty",
			format:   UnixTime,
			value:    "",
			fallback: time.UTC,
			wantErr:  true,
		},
		{
			name:     "unix_value_has_extra_dot",
			format:   UnixTime,
			value:    "1700000000.123.456",
			fallback: time.UTC,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				got time.Time
				err error
			)

			if tt.fallback == nil {
				got, err = ParseTime(tt.format, tt.value)
			} else {
				got, err = ParseTimeWithFallbackLocation(tt.format, tt.value, tt.fallback)
			}

			if tt.wantErr {
				require.Error(t, err)
				require.True(t, got.IsZero(), "time must be zero on error")

				return
			}

			require.NoError(t, err)
			require.True(t, tt.want.Equal(got), "want %s, got %s", tt.want.Format(time.RFC3339Nano), got.Format(time.RFC3339Nano))

			if tt.wantLocation != nil {
				require.Same(t, tt.wantLocation, got.Location(), "fallback location must be used as is")
			}

			if tt.wantZoneName != "" {
				require.Equal(t, tt.wantZoneName, got.Location().String())
			}
		})
	}
}
