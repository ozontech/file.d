package join

import (
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/plugin/action/join_template/sample"
	insaneJSON "github.com/ozontech/insane-json"
	"go.uber.org/zap"
)

// benchBuffSink prevents the compiler from optimizing the append results away.
var benchBuffSink []byte

// benchController is a no-op ActionPluginController: join.Plugin calls
// Propagate on flush, but for allocation counting we don't care where the
// event goes.
type benchController struct{}

func (benchController) Propagate(*pipeline.Event)                          {}
func (benchController) Spawn(*pipeline.Event, []*insaneJSON.Node)          {}
func (benchController) IncMaxEventSizeExceeded(...string)                  {}

// pyExceptionLines returns every non-empty line of the embedded py_exception
// sample without the "# ===next===" separators.
func pyExceptionLines() []string {
	content := strings.ReplaceAll(sample.PyException, "# ===next===\n", "")
	lines := make([]string, 0, 32)
	for line := range strings.SplitSeq(content, "\n") {
		if line == "" {
			continue
		}
		lines = append(lines, line)
	}
	return lines
}

// buildPyExceptionEvents wraps each py exception line into an event with the
// "log" field set, exactly like the decoder would after reading `{"log":"..."}`.
func buildPyExceptionEvents() []*pipeline.Event {
	lines := pyExceptionLines()
	events := make([]*pipeline.Event, 0, len(lines))
	for _, line := range lines {
		root, err := insaneJSON.DecodeString(`{"log":` + strconv.Quote(line+"\n") + `}`)
		if err != nil {
			panic(err)
		}
		events = append(events, &pipeline.Event{Root: root})
	}
	return events
}

// newBenchPlugin starts the join plugin with the regexps equivalent to the
// py_exception join_template checks:
//
//	start:    ^Traceback \(most recent call last\):
//	continue: (^\s)|(^[A-Za-z_][\w.]*:\s)
func newBenchPlugin(avgEventSize int) *Plugin {
	p := &Plugin{}
	p.Start(&Config{
		Field_:    []string{"log"},
		Start_:    regexp.MustCompile(`^Traceback \(most recent call last\):`),
		Continue_: regexp.MustCompile(`(^\s)|(^[A-Za-z_][\w.]*:\s)`),
	}, &pipeline.ActionPluginParams{
		PluginDefaultParams: pipeline.PluginDefaultParams{
			PipelineName:     "bench",
			PipelineSettings: &pipeline.Settings{AvgEventSize: avgEventSize},
		},
		Controller: benchController{},
		Logger:     zap.NewNop().Sugar(),
	})
	return p
}

// BenchmarkDoPyException measures the whole Do() flow for a complete py
// exception sequence, including both append sites (join.go:187 and 194).
// "avg_N" is the capacity preallocated in Start() from AvgEventSize.
func BenchmarkDoPyException(b *testing.B) {
	timeoutEvent := &pipeline.Event{}
	timeoutEvent.SetTimeoutKind()

	run := func(b *testing.B, avgEventSize int) {
		p := newBenchPlugin(avgEventSize)

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			b.StopTimer()
			// Rebuild events and the buffer outside the timed region so
			// only the Do() calls (and their appends) are counted.
			events := buildPyExceptionEvents()
			p.isJoining = false
			p.initial = nil
			p.buff = make([]byte, 0, avgEventSize)
			b.StartTimer()

			for _, ev := range events {
				p.Do(ev)
			}
			p.Do(timeoutEvent) // flush the last held event
		}
	}

	b.Run("avg_0", func(b *testing.B) { run(b, 0) })
	b.Run("avg_2048", func(b *testing.B) { run(b, 2048) })
}

// BenchmarkAppendStart isolates join.go:187:
//
//	p.buff = append(p.buff[:0], value...)
//
// where value is the first traceback line. "cap_0" starts cold (nil buffer),
// "cap_2048" reuses a 2048-byte buffer the way Start() would provide it.
func BenchmarkAppendStart(b *testing.B) {
	lines := pyExceptionLines()
	start := []byte(lines[0])

	b.Run("cap_0", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var buff []byte
			buff = append(buff[:0], start...)
			benchBuffSink = buff
		}
	})

	b.Run("cap_2048", func(b *testing.B) {
		buff := make([]byte, 0, 2048)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			buff = append(buff[:0], start...)
			benchBuffSink = buff
		}
	})
}

// BenchmarkAppendContinue isolates join.go:194:
//
//	p.buff = append(p.buff, value...)
//
// accumulating all continuation lines after the start line.
//
// "cold_cap_0" starts from a nil buffer each iteration and counts all
// allocations of the whole append sequence (seed line + continuations).
// "warm_cap_2048" keeps the buffer warm (Start()-like capacity) and resets
// only its length, showing the steady-state allocation behaviour.
func BenchmarkAppendContinue(b *testing.B) {
	lines := pyExceptionLines()
	start := []byte(lines[0])
	rest := make([][]byte, 0, len(lines)-1)
	for _, line := range lines[1:] {
		rest = append(rest, []byte(line))
	}

	b.Run("cold_cap_0", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buff := append([]byte(nil), start...)
			for _, line := range rest {
				buff = append(buff, line...)
			}
			benchBuffSink = buff
		}
	})

	b.Run("warm_cap_2048", func(b *testing.B) {
		buff := make([]byte, 0, 2048)
		buff = append(buff, start...)
		seedLen := len(buff)

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			buff = buff[:seedLen]
			for _, line := range rest {
				buff = append(buff, line...)
			}
		}
		benchBuffSink = buff
	})
}
