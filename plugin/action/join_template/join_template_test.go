package join_template

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/plugin/action/join_template/sample"
	"github.com/ozontech/file.d/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSimpleJoin(t *testing.T) {
	cases := []struct {
		name       string
		template   string
		templates  []string
		content    string
		expEvents  int32
		iterations int
	}{
		{
			name:       "should_ok_for_go_panic",
			template:   "go_panic",
			content:    sample.Panics,
			iterations: 100,
			expEvents:  18 * 100,
		},
		{
			name:       "should_ok_for_cs_exception",
			template:   "cs_exception",
			content:    sample.SharpException,
			iterations: 100,
			expEvents:  3 * 100,
		},
		{
			name:       "should_ok_for_go_data_race",
			template:   "go_data_race",
			content:    sample.GoDataRace,
			iterations: 100,
			expEvents:  3 * 3 * 100,
		},
		{
			name:       "should_ok_for_mixed",
			templates:  []string{"go_panic", "cs_exception", "go_data_race"},
			content:    sample.Panics + sample.SharpException + sample.GoDataRace,
			iterations: 100,
			expEvents:  (18 + 3 + 3*3) * 100,
		},
		{
			name:       "should_ok_for_sqlalchemy_exception",
			template:   "py_exception",
			content:    sample.SqlAlchemyException,
			iterations: 100,
			expEvents:  2 * 100,
		},
		{
			name:       "should_ok_for_exception_group",
			template:   "py_exception",
			content:    sample.ExceptionGroup,
			iterations: 100,
			expEvents:  2 * 100,
		},
		{
			name:       "should_ok_for_chained_exception",
			template:   "py_exception",
			content:    sample.ChainedException,
			iterations: 100,
			expEvents:  1 * 100,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			format := `{"log":"%s\n"}`
			content := strings.ReplaceAll(tt.content, "# ===next===\n", "")
			lines := make([]string, 0)
			for line := range strings.SplitSeq(content, "\n") {
				if line == "" {
					continue
				}
				lines = append(lines, fmt.Sprintf(format, line))
			}

			config := test.NewConfig(&Config{
				Field:     "log",
				Template:  tt.template,
				Templates: tt.templates,
			}, nil)

			p, input, output := test.NewPipelineMock(
				test.NewActionPluginStaticInfo(
					factory,
					config,
					pipeline.MatchModeAnd,
					nil,
					false,
				),
				"short_event_timeout",
			)

			inEvents := atomic.Int32{}
			input.SetInFn(func() {
				inEvents.Add(1)
			})

			outEvents := atomic.Int32{}
			lastID := atomic.Uint64{}
			output.SetOutFn(func(e *pipeline.Event) {
				outEvents.Add(1)
				id := lastID.Swap(e.SeqID)
				require.False(t, id != 0 && id >= e.SeqID)
			})

			for i := 0; i < tt.iterations; i++ {
				for m, line := range lines {
					input.In(0, "test.log", test.NewOffset(int64(i*10000+m)), []byte(line))
				}
			}

			var (
				i     = 0
				iters = 100
			)
			for ; i < iters; i++ {
				x := outEvents.Load()
				if x < tt.expEvents {
					time.Sleep(time.Millisecond * 100)
					continue
				}
				break
			}

			p.Stop()

			require.True(t, iters > i, "test timed out")
			assert.Equal(t, tt.expEvents, outEvents.Load(), "wrong out events count")
		})
	}
}

func TestJoinAfterNilNode(t *testing.T) {
	cases := []struct {
		name       string
		content    string
		expEvents  int32
		iterations int
	}{
		{
			name:       "should_ok_for_panics",
			content:    sample.PanicsWithNilNodes,
			iterations: 100,
			expEvents:  23 * 100,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			formatNode := `{"log":"%s\n"}`
			formatNilNode := `{"notlog":"%s\n"}`
			content := strings.ReplaceAll(tt.content, "# ===next===\n", "")
			lines := make([]string, 0)
			for line := range strings.SplitSeq(content, "\n") {
				if line == "" {
					continue
				}
				if strings.HasPrefix(line, "NilNode:") {
					lines = append(lines, fmt.Sprintf(formatNilNode, line))
					continue
				}
				lines = append(lines, fmt.Sprintf(formatNode, line))
			}

			config := test.NewConfig(&Config{
				Field:    "log",
				Template: "go_panic",
			}, nil)

			p, input, output := test.NewPipelineMock(
				test.NewActionPluginStaticInfo(
					factory,
					config,
					pipeline.MatchModeAnd,
					nil,
					false,
				),
				"short_event_timeout",
			)

			inEvents := atomic.Int32{}
			input.SetInFn(func() {
				inEvents.Add(1)
			})

			outEvents := atomic.Int32{}
			lastID := atomic.Uint64{}
			output.SetOutFn(func(e *pipeline.Event) {
				outEvents.Add(1)
				id := lastID.Swap(e.SeqID)
				require.False(t, id != 0 && id >= e.SeqID)
			})

			for i := 0; i < tt.iterations; i++ {
				for m, line := range lines {
					input.In(0, "test.log", test.NewOffset(int64(i*10000+m)), []byte(line))
				}
			}

			var (
				i           = 0
				iters       = 100
				prevX       = int32(0)
				repeatCount = 0
			)
			for ; i < iters; i++ {
				x := outEvents.Load()
				if x < tt.expEvents {
					time.Sleep(time.Millisecond * 100)
					if x == prevX {
						repeatCount++
					}
					prevX = x
					continue
				}
				break
			}

			p.Stop()

			assert.Equal(t, tt.expEvents, outEvents.Load(), "wrong out events count")
		})
	}
}

func TestChainedExceptionWithBlankLines(t *testing.T) {
	const iterations = 100

	content := strings.ReplaceAll(sample.ChainedException, "# ===next===\n", "")
	lines := make([]string, 0)
	for line := range strings.SplitSeq(content, "\n") {
		if line == "" {
			// An empty log line reaches the join plugin as an empty field value.
			lines = append(lines, `{"log":""}`)
			continue
		}
		lines = append(lines, fmt.Sprintf(`{"log":"%s\n"}`, line))
	}

	config := test.NewConfig(&Config{
		Field:    "log",
		Template: "py_exception",
	}, nil)

	p, input, output := test.NewPipelineMock(
		test.NewActionPluginStaticInfo(
			factory,
			config,
			pipeline.MatchModeAnd,
			nil,
			false,
		),
		"short_event_timeout",
	)

	input.SetInFn(func() {})

	outEvents := atomic.Int32{}
	lastID := atomic.Uint64{}
	output.SetOutFn(func(e *pipeline.Event) {
		outEvents.Add(1)
		id := lastID.Swap(e.SeqID)
		require.False(t, id != 0 && id >= e.SeqID)
	})

	for i := 0; i < iterations; i++ {
		for m, line := range lines {
			input.In(0, "test.log", test.NewOffset(int64(i*10000+m)), []byte(line))
		}
	}

	var (
		i     = 0
		iters = 100
	)
	for ; i < iters; i++ {
		if outEvents.Load() >= iterations {
			break
		}
		time.Sleep(time.Millisecond * 100)
	}

	p.Stop()

	require.True(t, iters > i, "test timed out")
	assert.Equal(t, int32(iterations), outEvents.Load(), "wrong out events count")
}
