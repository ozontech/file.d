package transform

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/plugin/action/transform/core"
	"github.com/ozontech/file.d/plugin/action/transform/runtime"
	insaneJSON "github.com/ozontech/insane-json"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
)

func TestPluginStateIsolationAfterReturn(t *testing.T) {
	t.Parallel()

	type testCase struct {
		name     string
		ending   string
		finished bool
	}
	tests := []testCase{
		{
			name:     "success",
			ending:   `.finished = true`,
			finished: true,
		},
		{
			name: "error",
			ending: `
				.failed = before(null, "-")
				.finished = true
			`,
		},
		{
			name:   "error in partially filled literals",
			ending: `.failed = {value: .value, items: [.value, 1 / 0]}`,
		},
		{
			name: "out of bounds array write",
			ending: `
				items = [10, 20]
				items[2] = 99
				.finished = true
			`,
		},
		{
			name: "abort",
			ending: `
				abort
				.finished = true
			`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := fmt.Sprintf(`
				if .seed {
					local = {"text": trim(.value, " "), "items": [.value]};
					%%local = trim(.value, " ")
				}
				if local != null {
					for index, item in [.value] {
						.out = local
						.meta = %%local
						%s
					}
				} else {
					.out = local
					.meta = %%local
					.index = index
					.item = item
				}
			`, tt.ending)
			p := newStateTestPlugin(t, t.Name(), source)
			state := p.state.Load()
			var firstFields map[string]core.Value
			var firstItems []core.Value
			wrapStateTestExpr(p, 1, func(ctx core.EvalContext) {
				if firstItems == nil {
					firstFields, firstItems = stateTestLocalLiteral(t, ctx)
				}
			})
			first := newStateTestEvent(t, `{"seed":true,"value":" first "}`, "first.log")
			second := newStateTestEvent(t, `{}`, "second.log")
			third := newStateTestEvent(t, `{"seed":true,"value":" third "}`, "third.log")

			require.Equal(t, pipeline.ActionPass, p.Do(first))
			require.Same(t, state, p.state.Load(), "sequential calls must reuse their state")
			require.Empty(t, firstFields)
			require.Len(t, firstItems, 1)
			require.Nil(t, firstItems[0])
			requireStateTestReleased(t, p)
			require.Equal(t, pipeline.ActionPass, p.Do(second))
			require.Equal(t, pipeline.ActionPass, p.Do(third))

			finished := ""
			if tt.finished {
				finished = `,"finished":true`
			}
			require.JSONEq(t, `{"seed":true,"value":" first ","out":{"text":"first","items":[" first "]},"meta":"first"`+finished+`}`, first.Root.EncodeToString())
			require.JSONEq(t, `{"out":null,"meta":null,"index":null,"item":null}`, second.Root.EncodeToString())
			require.JSONEq(t, `{"seed":true,"value":" third ","out":{"text":"third","items":[" third "]},"meta":"third"`+finished+`}`, third.Root.EncodeToString())
			require.Same(t, state, p.state.Load())
			requireStateTestReleased(t, p)
		})
	}
}

func TestPluginStatesSharePreparedProgram(t *testing.T) {
	t.Parallel()

	const source = `
		local = trim(.value, " ");
		%local = local
		fields = {}
		fields.text = local
		fields.meta = %local
		parts = [null, null]
		parts[0] = upcase(fields.text)
		parts[1] = before(fields.meta, "-")
		.out = join(parts, ":")
		.parts = parse_regex_all(local, r'(\d+)', limit: 1, group: 1)
	`
	plugins := make([]*Plugin, 4)
	for i := range plugins {
		plugins[i] = newStateTestPlugin(t, t.Name(), source)
		if i > 0 {
			require.Same(t, plugins[0].program.expressions[0], plugins[i].program.expressions[0])
			require.NotSame(t, plugins[0].state.Load(), plugins[i].state.Load())
		}
	}
	assign, ok := plugins[0].program.expressions[0].(*core.AssignExpr)
	require.True(t, ok)
	call, ok := assign.Value.(*core.CallExpr)
	require.True(t, ok)
	require.NotNil(t, call.Plan)

	for i, p := range plugins {
		t.Run(fmt.Sprintf("worker_%d", i), func(t *testing.T) {
			t.Parallel()

			for j := range 12 {
				input := fmt.Sprintf(`{"value":" w%d-%d "}`, i, j)
				event := newStateTestEvent(t, input, fmt.Sprintf("worker_%d.log", i))
				require.Equal(t, pipeline.ActionPass, p.Do(event))
				want := fmt.Sprintf(`{"value":" w%d-%d ","out":"W%d-%d:w%d","parts":["%d"]}`, i, j, i, j, i, i)
				require.JSONEq(t, want, event.Root.EncodeToString())
			}
			requireStateTestReleased(t, p)
		})
	}
}

func TestPluginStateConcurrentCalls(t *testing.T) {
	t.Parallel()

	p := newStateTestPlugin(t, t.Name(), stateTestOverlapSource)
	entered := make(chan core.EvalContext, 2)
	release := make(chan struct{})
	wrapStateTestExpr(p, 2, func(ctx core.EvalContext) {
		entered <- ctx
		<-release
	})
	first := newStateTestEvent(t, `{"value":"first"}`, "first.log")
	second := newStateTestEvent(t, `{"value":"second"}`, "second.log")
	results := make(chan pipeline.ActionResult, 2)
	go func() { results <- p.Do(first) }()
	go func() { results <- p.Do(second) }()

	contexts := make([]core.EvalContext, 0, 2)
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for range 2 {
		select {
		case ctx := <-entered:
			contexts = append(contexts, ctx)
		case <-timer.C:
			close(release)
			<-results
			<-results
			t.Fatal("both calls must enter evaluation before either call returns")
		}
	}
	close(release)
	firstResult, secondResult := <-results, <-results

	require.NotSame(t, contexts[0], contexts[1])
	require.Equal(t, pipeline.ActionPass, firstResult)
	require.Equal(t, pipeline.ActionPass, secondResult)
	require.JSONEq(t, `{"value":"first","out":"FIRST","meta":"first"}`, first.Root.EncodeToString())
	require.JSONEq(t, `{"value":"second","out":"SECOND","meta":"second"}`, second.Root.EncodeToString())
	requireStateTestReleased(t, p)
}

func TestPluginStateReentrantCall(t *testing.T) {
	t.Parallel()

	p := newStateTestPlugin(t, t.Name(), `
		arrays = [null, null]
		objects = [null, null]
		for i, _ in arrays {
			arrays[i] = [i]
			objects[i] = {n: i}
		}
		local = .value;
		%local = trim(.value, " ")
		.out = {arrays: arrays, objects: objects, value: upcase(local), meta: %local}
	`)
	outer := newStateTestEvent(t, `{"value":"outer"}`, "outer.log")
	inner := newStateTestEvent(t, `{"value":"inner"}`, "inner.log")
	var outerContext, innerContext core.EvalContext
	var innerResult pipeline.ActionResult
	wrapStateTestExpr(p, len(p.program.expressions)-1, func(ctx core.EvalContext) {
		target := ctx.GetTarget().(*runtime.RootTarget)
		if target.SourceName == "outer.log" {
			outerContext = ctx
			innerResult = p.Do(inner)
		} else {
			innerContext = ctx
		}
	})

	require.Equal(t, pipeline.ActionPass, p.Do(outer))
	require.Equal(t, pipeline.ActionPass, innerResult)
	require.NotNil(t, outerContext)
	require.NotNil(t, innerContext)
	require.NotSame(t, outerContext, innerContext)
	require.JSONEq(t, `{
		"value":"outer",
		"out":{"arrays":[[0],[1]],"objects":[{"n":0},{"n":1}],"value":"OUTER","meta":"outer"}
	}`, outer.Root.EncodeToString())
	require.JSONEq(t, `{
		"value":"inner",
		"out":{"arrays":[[0],[1]],"objects":[{"n":0},{"n":1}],"value":"INNER","meta":"inner"}
	}`, inner.Root.EncodeToString())
	requireStateTestReleased(t, p)
}

func TestPluginDoReusesLiteralBuffers(t *testing.T) {
	t.Parallel()

	p := newStateTestPlugin(t, t.Name(), `
		n = .value + 0
		local = {n: n, items: [n]}
		.out = local
	`)
	first := newStateTestEvent(t, `{"value":1}`, "first.log")
	second := newStateTestEvent(t, `{"value":2}`, "second.log")

	var firstObject map[string]core.Value
	var firstArray []core.Value
	wrapStateTestExpr(p, 2, func(ctx core.EvalContext) {
		if firstArray == nil {
			firstObject, firstArray = stateTestLocalLiteral(t, ctx)
			return
		}
		// The second evaluation must have populated the first event's containers.
		want := core.IntegerValue{V: 2}
		require.Equal(t, want, firstArray[0])
		require.Equal(t, want, firstObject["n"])
	})
	require.Equal(t, pipeline.ActionPass, p.Do(first))
	require.Len(t, firstArray, 1)
	require.Nil(t, firstArray[0])
	require.Empty(t, firstObject)
	require.Equal(t, pipeline.ActionPass, p.Do(second))
	require.JSONEq(t, `{"value":1,"out":{"n":1,"items":[1]}}`, first.Root.EncodeToString())
	require.JSONEq(t, `{"value":2,"out":{"n":2,"items":[2]}}`, second.Root.EncodeToString())
}

func TestPluginStatePreviousOutputDuringReuse(t *testing.T) {
	t.Parallel()

	p := newStateTestPlugin(t, t.Name(), stateTestOverlapSource)
	first := newStateTestEvent(t, `{"value":"first"}`, "first.log")
	next := newStateTestEvent(t, `{"value":"next"}`, "next.log")
	require.Equal(t, pipeline.ActionPass, p.Do(first))

	entered := make(chan struct{})
	release := make(chan struct{})
	wrapStateTestExpr(p, 2, func(core.EvalContext) {
		close(entered)
		<-release
	})
	result := make(chan pipeline.ActionResult, 1)
	go func() { result <- p.Do(next) }()

	// The next event already owns the reused workspace while the previous
	// output is read. Continue reading during the remaining writes and reset.
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-entered:
	case <-result:
		close(release)
		t.Fatal("the next event returned before reaching the overlap check")
	case <-timer.C:
		close(release)
		<-result
		t.Fatal("the next event did not reach the overlap check")
	}
	close(release)
	var changed bool
	for range 100 {
		if first.Root.Dig("out").AsString() != "FIRST" || first.Root.Dig("meta").AsString() != "first" {
			changed = true
			break
		}
	}
	nextResult := <-result
	require.False(t, changed, "the previous output must not depend on reusable state")
	require.Equal(t, pipeline.ActionPass, nextResult)
	require.JSONEq(t, `{"value":"first","out":"FIRST","meta":"first"}`, first.Root.EncodeToString())
	require.JSONEq(t, `{"value":"next","out":"NEXT","meta":"next"}`, next.Root.EncodeToString())
	requireStateTestReleased(t, p)
}

func TestPluginStateCleanupAfterPanic(t *testing.T) {
	t.Parallel()

	p := newStateTestPlugin(t, t.Name(), `
		if .seed {
			local = {items: [.value]};
			%local = trim(.value, " ")
		}
		.out = local
		.meta = %local
	`)
	state := p.state.Load()
	panicNext := true
	var fields map[string]core.Value
	var items []core.Value
	wrapStateTestExpr(p, 1, func(ctx core.EvalContext) {
		if panicNext {
			fields, items = stateTestLocalLiteral(t, ctx)
			panicNext = false
			panic("evaluation panic")
		}
	})
	first := newStateTestEvent(t, `{"seed":true,"value":"first"}`, "first.log")
	second := newStateTestEvent(t, `{}`, "second.log")

	require.PanicsWithValue(t, "evaluation panic", func() { p.Do(first) })
	require.Same(t, state, p.state.Load())
	require.Empty(t, fields)
	require.Len(t, items, 1)
	require.Nil(t, items[0])
	requireStateTestReleased(t, p)
	require.Equal(t, pipeline.ActionPass, p.Do(second))
	require.JSONEq(t, `{"out":null,"meta":null}`, second.Root.EncodeToString())
	requireStateTestReleased(t, p)
}

func TestPluginCompositeOutputDuringConcurrentReuse(t *testing.T) {
	t.Parallel()

	p := newStateTestPlugin(t, t.Name(), `
		.copy = {label: .value, items: [.value, "<&>"]}
		.raw_copy = .raw
		.again = .copy
		del .again
	`)
	previous := newStateTestEvent(t, `{"value":"previous","raw":1.50}`, "previous.log")
	require.Equal(t, pipeline.ActionPass, p.Do(previous))
	wantPrevious := previous.Root.EncodeToString()
	require.JSONEq(t, `{"value":"previous","raw":1.50,"copy":{"label":"previous","items":["previous","<&>"]},"raw_copy":1.50}`, wantPrevious)

	type testCase struct {
		name  string
		input string
		want  string
	}
	tests := []testCase{
		{
			name:  "first",
			input: `{"value":"first","raw":1e3}`,
			want:  `{"value":"first","raw":1e3,"copy":{"label":"first","items":["first","<&>"]},"raw_copy":1e3}`,
		},
		{
			name:  "second",
			input: `{"value":"second","raw":-0}`,
			want:  `{"value":"second","raw":-0,"copy":{"label":"second","items":["second","<&>"]},"raw_copy":-0}`,
		},
	}
	events := make([]*pipeline.Event, len(tests))
	for i, tc := range tests {
		events[i] = newStateTestEvent(t, tc.input, tc.name)
	}
	entered := make(chan core.EvalContext, len(events))
	release := make(chan struct{})
	wrapStateTestExpr(p, 1, func(ctx core.EvalContext) {
		entered <- ctx
		<-release
	})
	results := make(chan pipeline.ActionResult, len(events))
	for _, event := range events {
		go func() { results <- p.Do(event) }()
	}

	// Both executions have already serialized one composite and still own
	// their workspaces. The previous output must survive further writes/reset.
	contexts := make([]core.EvalContext, 0, len(events))
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for range events {
		select {
		case ctx := <-entered:
			contexts = append(contexts, ctx)
		case <-results:
			close(release)
			for range len(events) - 1 {
				<-results
			}
			t.Fatal("execution returned before the composite overlap check")
		case <-timer.C:
			close(release)
			for range events {
				<-results
			}
			t.Fatal("executions did not reach the composite overlap check")
		}
	}
	close(release)
	var changed bool
	for range 100 {
		if previous.Root.EncodeToString() != wantPrevious {
			changed = true
		}
	}
	actions := make([]pipeline.ActionResult, len(events))
	for i := range actions {
		actions[i] = <-results
	}
	require.NotSame(t, contexts[0], contexts[1])
	require.False(t, changed, "previous output must own its serialized data")
	for i, action := range actions {
		require.Equal(t, pipeline.ActionPass, action)
		require.JSONEq(t, tests[i].want, events[i].Root.EncodeToString())
		require.Equal(t, events[i].Root.Dig("raw").AsString(), events[i].Root.Dig("raw_copy").AsString())
	}
	require.Equal(t, wantPrevious, previous.Root.EncodeToString())
	requireStateTestReleased(t, p)
}

func TestPluginFieldOperationsConcurrentEvents(t *testing.T) {
	t.Parallel()

	p := newStateTestPlugin(t, t.Name(), `
		.present = exists(.source)
		.saved = .source
		.moved = rename(.source, .destination)
		if .fail {
			rename(.destination, .destination.child)
		}
		.destination.value = "updated"
		.finished = true
	`)
	for worker := range 8 {
		t.Run(fmt.Sprintf("worker_%d", worker), func(t *testing.T) {
			t.Parallel()

			// Retain previous events while subsequent calls reuse execution state.
			events := make([]*pipeline.Event, 0, 24)
			for i := range 24 {
				input := fmt.Sprintf(`{"source":{"value":"%d/%d"},"fail":%t}`, worker, i, i%2 == 0)
				event := newStateTestEvent(t, input, "fields.log")
				require.Equal(t, pipeline.ActionPass, p.Do(event))
				events = append(events, event)
			}
			for i, event := range events {
				value := fmt.Sprintf("%d/%d", worker, i)
				destination := value
				finished := ""
				if i%2 != 0 {
					destination = "updated"
					finished = `,"finished":true`
				}
				want := fmt.Sprintf(`{"saved":{"value":%q},"destination":{"value":%q},"present":true,"moved":true,"fail":%t%s}`,
					value, destination, i%2 == 0, finished)
				require.JSONEq(t, want, event.Root.EncodeToString())
			}
		})
	}
}

func TestPluginJoinResultsSurviveReuse(t *testing.T) {
	t.Parallel()

	type testCase struct {
		name     string
		ending   string
		finished bool
	}
	tests := []testCase{
		{
			name:     "success",
			ending:   `.finished = true`,
			finished: true,
		},
		{
			name: "error",
			ending: `
				.failed = join(["prefix", 7], ",")
				.finished = true
			`,
		},
		{
			name: "abort",
			ending: `
				abort
				.finished = true
			`,
		},
	}
	largeParts := make([]string, 4096)
	for i := range largeParts {
		largeParts[i] = fmt.Sprintf("large-%d", i)
	}
	inputs := []stateJoinTestInput{
		{
			Parts:     largeParts,
			Tail:      []string{"large", "tail"},
			Separator: "/",
		},
		{
			Parts:     []string{"small", "value"},
			Tail:      []string{"small", "tail"},
			Separator: ":",
		},
		{
			Parts:     []string{"singleton"},
			Tail:      []string{"last"},
			Separator: "unused",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := newStateTestPlugin(t, t.Name(), stateJoinTestSource+tt.ending)
			state := p.state.Load()
			events := make([]*pipeline.Event, len(inputs))
			for i, input := range inputs {
				events[i] = newStateJoinTestEvent(t, fmt.Sprintf("event_%d", i), input)
				require.Equal(t, pipeline.ActionPass, p.Do(events[i]))
				require.Same(t, state, p.state.Load())
				requireStateTestReleased(t, p)
			}

			// Read every result after later calls have reused and reset the
			// workspace, including the singleton fast path in strings.Join.
			for i, event := range events {
				requireStateJoinTestOutput(t, event, inputs[i])
				require.Equal(t, tt.finished, event.Root.Dig("finished").AsBool())
				require.Nil(t, event.Root.Dig("failed"))
			}
		})
	}
}

func TestPluginJoinOutputDuringConcurrentReuse(t *testing.T) {
	t.Parallel()

	p := newStateTestPlugin(t, t.Name(), stateJoinTestSource)
	other := newStateTestPlugin(t, t.Name(), stateJoinTestSource)
	require.Same(t, p.program.expressions[0], other.program.expressions[0])
	previousInput := stateJoinTestInput{
		Parts:     []string{"previous", "result"},
		Tail:      []string{"previous", "tail"},
		Separator: ":",
	}
	previous := newStateJoinTestEvent(t, "previous", previousInput)
	require.Equal(t, pipeline.ActionPass, p.Do(previous))
	wantPrevious := previous.Root.EncodeToString()

	plugins := []*Plugin{p, p, other}
	events := make([]*pipeline.Event, len(plugins))
	inputs := make([]stateJoinTestInput, len(plugins))
	for i := range plugins {
		parts := make([]string, 64)
		for j := range parts {
			parts[j] = fmt.Sprintf("worker-%d-part-%d", i, j)
		}
		inputs[i] = stateJoinTestInput{
			Parts:     parts,
			Tail:      []string{fmt.Sprintf("worker-%d", i), "tail"},
			Separator: ":",
		}
		events[i] = newStateJoinTestEvent(t, fmt.Sprintf("worker_%d", i), inputs[i])
	}
	entered := make(chan core.EvalContext, len(plugins))
	release := make(chan struct{})
	before := func(ctx core.EvalContext) {
		entered <- ctx
		<-release
	}
	wrapStateTestExpr(p, 1, before)
	wrapStateTestExpr(other, 1, before)
	results := make(chan pipeline.ActionResult, len(plugins))
	for i, plugin := range plugins {
		go func() { results <- plugin.Do(events[i]) }()
	}

	// Each execution has a joined local before any nested join starts.
	// Two calls share the plugin; the third shares its prepared program.
	contexts := make([]core.EvalContext, 0, len(plugins))
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for range plugins {
		select {
		case ctx := <-entered:
			contexts = append(contexts, ctx)
		case <-results:
			close(release)
			for range len(plugins) - 1 {
				<-results
			}
			t.Fatal("execution returned before the join overlap check")
		case <-timer.C:
			close(release)
			for range plugins {
				<-results
			}
			t.Fatal("executions did not reach the join overlap check")
		}
	}
	close(release)
	var changed bool
	for range 1000 {
		if previous.Root.EncodeToString() != wantPrevious {
			changed = true
		}
	}
	actions := make([]pipeline.ActionResult, len(plugins))
	for i := range actions {
		actions[i] = <-results
	}
	require.NotSame(t, contexts[0], contexts[1])
	require.NotSame(t, contexts[0], contexts[2])
	require.NotSame(t, contexts[1], contexts[2])
	require.False(t, changed, "previous output must not depend on join scratch storage")
	require.Equal(t, wantPrevious, previous.Root.EncodeToString())
	for i, event := range events {
		require.Equal(t, pipeline.ActionPass, actions[i])
		requireStateJoinTestOutput(t, event, inputs[i])
	}
	requireStateTestReleased(t, p)
	requireStateTestReleased(t, other)
}

func TestPluginJoinResultsSurviveReentrantCall(t *testing.T) {
	t.Parallel()

	p := newStateTestPlugin(t, t.Name(), stateJoinTestSource)
	outerInput := stateJoinTestInput{
		Parts:     []string{"outer", "result"},
		Tail:      []string{"outer", "tail"},
		Separator: ":",
	}
	innerInput := stateJoinTestInput{
		Parts:     []string{"inner", "result"},
		Tail:      []string{"inner", "tail"},
		Separator: "/",
	}
	outer := newStateJoinTestEvent(t, "outer", outerInput)
	inner := newStateJoinTestEvent(t, "inner", innerInput)
	var outerContext, innerContext core.EvalContext
	var innerResult pipeline.ActionResult
	wrapStateTestExpr(p, 1, func(ctx core.EvalContext) {
		if ctx.GetTarget().(*runtime.RootTarget).SourceName == "outer" {
			outerContext = ctx
			innerResult = p.Do(inner)
		} else {
			innerContext = ctx
		}
	})

	require.Equal(t, pipeline.ActionPass, p.Do(outer))
	require.Equal(t, pipeline.ActionPass, innerResult)
	require.NotNil(t, outerContext)
	require.NotNil(t, innerContext)
	require.NotSame(t, outerContext, innerContext)
	requireStateJoinTestOutput(t, outer, outerInput)
	requireStateJoinTestOutput(t, inner, innerInput)
	requireStateTestReleased(t, p)
}

func TestPluginSliceResultsSurviveConcurrentReuse(t *testing.T) {
	t.Parallel()

	const source = `
		first = slice(.value, 1, end: 17);
		%saved = first
		items = [first, {tail: slice(.value, -12)}]
		key = slice(.key, 1, end: -1)
		.dynamic = {}
		.dynamic[key] = slice(slice(.value, 2), 0, end: 8)
		.value = "overwritten"
		.key = "overwritten"
		.out = {local: first, metadata: %saved, items: items}
		.again = slice(.replacement, 1, end: 5)
		.replacement = "overwritten"
	`
	plugins := []*Plugin{
		newStateTestPlugin(t, t.Name(), source),
		newStateTestPlugin(t, t.Name(), source),
	}
	require.Same(t, plugins[0].program.expressions[0], plugins[1].program.expressions[0])
	require.NotSame(t, plugins[0].state.Load(), plugins[1].state.Load())

	for worker := range 4 {
		t.Run(fmt.Sprintf("worker_%d", worker), func(t *testing.T) {
			t.Parallel()

			p := plugins[worker%len(plugins)]
			type expectedEvent struct {
				event *pipeline.Event
				want  string
			}
			var previous []expectedEvent
			for iteration := range 8 {
				value := strings.Repeat(fmt.Sprintf("w%d-e%d-界🙂запрос/", worker, iteration), 256)
				key := fmt.Sprintf("worker_%d_event_%d", worker, iteration)
				replacement := fmt.Sprintf("次%d-%d🙂replacement", worker, iteration)
				input, err := json.Marshal(map[string]any{
					"value":       value,
					"key":         "界" + key + "🙂",
					"replacement": replacement,
				})
				require.NoError(t, err)
				event := newStateTestEvent(t, string(input), t.Name())

				// The reference keeps the old rune-based semantics and does not
				// call the optimized function to derive expected output.
				runes := []rune(value)
				first := string(runes[1:17])
				want, err := json.Marshal(map[string]any{
					"value":       "overwritten",
					"key":         "overwritten",
					"replacement": "overwritten",
					"dynamic": map[string]string{
						key: string(runes[2:10]),
					},
					"out": map[string]any{
						"local":    first,
						"metadata": first,
						"items": []any{
							first,
							map[string]string{"tail": string(runes[len(runes)-12:])},
						},
					},
					"again": string([]rune(replacement)[1:5]),
				})
				require.NoError(t, err)
				require.Equal(t, pipeline.ActionPass, p.Do(event))
				previous = append(previous, expectedEvent{
					event: event,
					want:  string(want),
				})

				// Recheck earlier events after each subsequent Do while the
				// other workers continue on the same plugin and shared program.
				for _, output := range previous {
					require.JSONEq(t, output.want, output.event.Root.EncodeToString())
				}
			}
		})
	}
}

func TestPluginToStringResultsSurviveConcurrentReuse(t *testing.T) {
	t.Parallel()

	const source = `
		first = to_string(.values);
		%first = first
		second = to_string(.object);
		%second = second
		items = [first, second, to_string([first, to_string([second, 7])])]
		key = to_string(.key)
		.dynamic = {}
		.dynamic[key] = to_string([join(.tail, "/"), first, second])
		.again = join([to_string(.values), to_string(.object)], "|")
		.values = "overwritten"
		.object = "overwritten"
		.key = "overwritten"
		.tail = "overwritten"
		.out = {first: first, second: second, metadata: [%first, %second], items: items}
	`
	plugins := []*Plugin{
		newStateTestPlugin(t, t.Name(), source),
		newStateTestPlugin(t, t.Name(), source),
	}
	require.Same(t, plugins[0].program.expressions[0], plugins[1].program.expressions[0])
	require.NotSame(t, plugins[0].state.Load(), plugins[1].state.Load())

	type inputSize struct {
		name  string
		count int
	}
	sizes := []inputSize{
		{
			name:  "large",
			count: 256,
		},
		{
			name:  "small",
			count: 4,
		},
		{
			name:  "tiny",
			count: 2,
		},
	}
	for worker := range 4 {
		t.Run(fmt.Sprintf("worker_%d", worker), func(t *testing.T) {
			t.Parallel()

			p := plugins[worker%len(plugins)]
			type expectedEvent struct {
				event *pipeline.Event
				want  string
			}
			var previous []expectedEvent
			for round := range 2 {
				for _, size := range sizes {
					marker := fmt.Sprintf("worker_%d_round_%d_%s", worker, round, size.name)
					values := make([]string, size.count)
					for i := range values {
						values[i] = fmt.Sprintf("%s-value_%d-界🙂\n\"quoted\"", marker, i)
					}
					left := []string{marker, "nested界"}
					right := []string{"tail", marker}
					tail := []string{marker, "joined🙂"}
					input, err := json.Marshal(map[string]any{
						"values": values,
						"object": map[string]any{"nested": [][]string{left, right}},
						"key":    []any{marker, round},
						"tail":   tail,
					})
					require.NoError(t, err)
					event := newStateTestEvent(t, string(input), marker)

					// Derive the expected display syntax independently of Value.String
					// and keep formatted objects to one key, whose order is stable.
					first := stateToStringExpectedArray(values)
					second := fmt.Sprintf(`{"nested": [%s, %s]}`,
						stateToStringExpectedArray(left), stateToStringExpectedArray(right))
					inner := "[" + strconv.Quote(second) + ", 7]"
					key := fmt.Sprintf("[%q, %d]", marker, round)
					want, err := json.Marshal(map[string]any{
						"values": "overwritten",
						"object": "overwritten",
						"key":    "overwritten",
						"tail":   "overwritten",
						"dynamic": map[string]string{
							key: stateToStringExpectedArray([]string{strings.Join(tail, "/"), first, second}),
						},
						"again": first + "|" + second,
						"out": map[string]any{
							"first":    first,
							"second":   second,
							"metadata": []string{first, second},
							"items": []string{
								first,
								second,
								stateToStringExpectedArray([]string{first, inner}),
							},
						},
					})
					require.NoError(t, err)
					require.Equal(t, pipeline.ActionPass, p.Do(event))
					previous = append(previous, expectedEvent{
						event: event,
						want:  string(want),
					})

					// Later large and small calls share scratch with join while other
					// workers execute the same plugin and prepared program.
					for _, output := range previous {
						require.JSONEq(t, output.want, output.event.Root.EncodeToString())
					}
				}
			}
		})
	}
}

func TestPluginStdlibScratchSurvivesInterruptedExecution(t *testing.T) {
	t.Parallel()

	type testCase struct {
		name      string
		ending    string
		wantPanic bool
	}
	tests := []testCase{
		{
			name:   "function error after partial fill",
			ending: `.failed = join(["first", "second", 7], "/")`,
		},
		{
			name:   "abort",
			ending: `abort`,
		},
		{
			name:      "panic",
			wantPanic: true,
		},
	}
	type eventCase struct {
		name        string
		count       int
		interrupted bool
	}
	eventCases := []eventCase{
		{
			name:  "previous",
			count: 64,
		},
		{
			name:        "interrupted",
			count:       256,
			interrupted: true,
		},
		{
			name:  "next",
			count: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := `
				.before = [saved, %saved]
				saved = to_string(.values);
				%saved = saved
				joined = join(.values, "|")
				prefix = slice(joined, 0, end: 8)
				.out = {text: saved, joined: joined, prefix: prefix, metadata: %saved}
				.values = "overwritten"
			`
			if tt.ending != "" {
				source += "\nif .interrupt {\n" + tt.ending + "\n}\n"
			}
			source += "\n.finished = true\n"
			p := newStateTestPlugin(t, t.Name(), source)
			state := p.state.Load()
			if tt.wantPanic {
				// The helper copies the expression slice before wrapping it, so
				// the cached prepared program remains unchanged for other users.
				wrapStateTestExpr(p, len(p.program.expressions)-1, func(ctx core.EvalContext) {
					if ctx.GetTarget().(*runtime.RootTarget).SourceName == "interrupted" {
						panic("stdlib cleanup panic")
					}
				})
			}
			type expectedEvent struct {
				event *pipeline.Event
				want  string
			}
			var outputs []expectedEvent
			for _, input := range eventCases {
				values := make([]string, input.count)
				for i := range values {
					values[i] = fmt.Sprintf("%s-界🙂-%d", input.name, i)
				}
				encoded, err := json.Marshal(map[string]any{
					"values":    values,
					"interrupt": input.interrupted,
				})
				require.NoError(t, err)
				event := newStateTestEvent(t, string(encoded), input.name)
				if tt.wantPanic && input.interrupted {
					require.PanicsWithValue(t, "stdlib cleanup panic", func() { p.Do(event) })
				} else {
					require.Equal(t, pipeline.ActionPass, p.Do(event))
				}
				require.Same(t, state, p.state.Load(), "interrupted calls must return their execution state")
				requireStateTestReleased(t, p)

				joined := strings.Join(values, "|")
				formatted := stateToStringExpectedArray(values)
				want := map[string]any{
					"values":    "overwritten",
					"interrupt": input.interrupted,
					"before":    []any{nil, nil},
					"out": map[string]string{
						"text":     formatted,
						"joined":   joined,
						"prefix":   string([]rune(joined)[:8]),
						"metadata": formatted,
					},
				}
				if !input.interrupted {
					want["finished"] = true
				}
				wantJSON, err := json.Marshal(want)
				require.NoError(t, err)
				outputs = append(outputs, expectedEvent{
					event: event,
					want:  string(wantJSON),
				})

				// Both functions reuse one cache across success, interruption,
				// and recovery; all earlier event outputs must remain intact.
				for _, output := range outputs {
					require.JSONEq(t, output.want, output.event.Root.EncodeToString())
				}
			}
		})
	}
}

const stateTestOverlapSource = `
	local = .value;
	%local = trim(.value, " ")
	.out = upcase(local)
	.meta = %local
`

type stateTestExpr struct {
	core.Expr
	before func(core.EvalContext)
}

func (e stateTestExpr) Eval(ctx core.EvalContext) (core.Value, error) {
	e.before(ctx)
	return e.Expr.Eval(ctx)
}

func wrapStateTestExpr(p *Plugin, index int, before func(core.EvalContext)) {
	expressions := slices.Clone(p.program.expressions)
	expressions[index] = stateTestExpr{
		Expr:   expressions[index],
		before: before,
	}
	p.program = Program{expressions: expressions}
}

func newStateTestPlugin(t *testing.T, pipelineName, source string) *Plugin {
	t.Helper()
	p := &Plugin{}
	p.Start(&Config{Source: source}, &pipeline.ActionPluginParams{
		PluginDefaultParams: pipeline.PluginDefaultParams{PipelineName: pipelineName},
		Logger:              zaptest.NewLogger(t, zaptest.WrapOptions(zap.WithFatalHook(zapcore.WriteThenPanic))).Sugar(),
	})
	t.Cleanup(p.Stop)
	return p
}

func newStateTestEvent(t *testing.T, input, sourceName string) *pipeline.Event {
	t.Helper()
	root, err := insaneJSON.DecodeString(input)
	require.NoError(t, err)
	t.Cleanup(func() { insaneJSON.Release(root) })
	return &pipeline.Event{
		Root:       root,
		SourceName: sourceName,
	}
}

func requireStateTestReleased(t *testing.T, p *Plugin) {
	t.Helper()
	state := p.state.Load()
	require.NotNil(t, state)
	require.Nil(t, state.target.Root)
	require.Empty(t, state.target.SourceName)
}

func stateTestLocalLiteral(t *testing.T, ctx core.EvalContext) (map[string]core.Value, []core.Value) {
	t.Helper()
	value, ok := ctx.GetVar("local")
	require.True(t, ok)
	fields := value.(core.ObjectValue).V
	return fields, fields["items"].(core.ArrayValue).V
}

const stateJoinTestSource = `
	first = join(.parts, .separator);
	%saved = first
	items = [first, join([join(.tail, "/"), first], ":")]
	.out = {first: first, items: items, saved: %saved}
	.again = join(.tail, "-")
`

type stateJoinTestInput struct {
	Parts     []string `json:"parts"`
	Tail      []string `json:"tail"`
	Separator string   `json:"separator"`
}

func newStateJoinTestEvent(t *testing.T, name string, input stateJoinTestInput) *pipeline.Event {
	t.Helper()
	encoded, err := json.Marshal(input)
	require.NoError(t, err)
	return newStateTestEvent(t, string(encoded), name)
}

func requireStateJoinTestOutput(t *testing.T, event *pipeline.Event, input stateJoinTestInput) {
	t.Helper()
	first := strings.Join(input.Parts, input.Separator)
	want, err := json.Marshal(map[string]any{
		"first": first,
		"items": []string{first, strings.Join(input.Tail, "/") + ":" + first},
		"saved": first,
	})
	require.NoError(t, err)
	require.JSONEq(t, string(want), event.Root.Dig("out").EncodeToString())
	require.Equal(t, strings.Join(input.Tail, "-"), event.Root.Dig("again").AsString())
}

func stateToStringExpectedArray(values []string) string {
	quoted := make([]string, len(values))
	for i, value := range values {
		quoted[i] = strconv.Quote(value)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}
