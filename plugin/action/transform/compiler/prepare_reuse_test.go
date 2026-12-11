package compiler

import (
	"fmt"
	"testing"

	"github.com/ozontech/file.d/plugin/action/transform/core"
	"github.com/ozontech/file.d/plugin/action/transform/runtime"
	"github.com/ozontech/file.d/plugin/action/transform/stdlib"
	insaneJSON "github.com/ozontech/insane-json"
	"github.com/stretchr/testify/require"
)

func runCallsWithContext(t *testing.T, exprs []core.Expr, ctx *runtime.Context, target *runtime.RootTarget, input string) (*insaneJSON.Root, error) {
	t.Helper()

	root, err := insaneJSON.DecodeString(input)
	require.NoError(t, err)
	// Keep earlier events alive while later runs reuse the same execution state.
	t.Cleanup(func() { insaneJSON.Release(root) })
	target.Root = root
	target.SourceName = "reuse.log"
	defer target.Reset()
	defer ctx.Reset()

	for _, expr := range exprs {
		if _, err := expr.Eval(ctx); err != nil {
			return root, err
		}
	}
	return root, nil
}

func TestCallFramesReusePreservesEvents(t *testing.T) {
	t.Parallel()

	const source = `
		first = upcase(before(.value, "-"));
		%first = first
		groups = parse_regex_all(.value, r'([a-z]+)[-!]', limit: 1, group: 1)
		all = parse_regex_all(.value, r'([a-z]+)[-!]')
		fallback = lookup("missing", {}, default: {saved: first})
		unchanged = lookup(.value, {})
		tail = slice(.value, 1, end: 3)
		full = slice(.value, 1)
		nested = join([first, upcase(between(.value, "-", "!"))], ":")
		.out = [first, %first, groups, all, fallback, unchanged, tail, full, nested]
	`

	type testCase struct {
		name     string
		prepared bool
	}

	tests := []testCase{
		{
			name:     "general",
			prepared: false,
		},
		{
			name:     "prepared",
			prepared: true,
		},
	}

	type eventCase struct {
		input     string
		wantEvent string
	}

	events := []eventCase{
		{
			input:     `{"value":"alpha-beta!"}`,
			wantEvent: `{"value":"alpha-beta!","out":["ALPHA","ALPHA",["alpha"],["alpha-","beta!"],{"saved":"ALPHA"},"alpha-beta!","lp","lpha-beta!","ALPHA:BETA"]}`,
		},
		{
			input:     `{"value":"gamma-delta!"}`,
			wantEvent: `{"value":"gamma-delta!","out":["GAMMA","GAMMA",["gamma"],["gamma-","delta!"],{"saved":"GAMMA"},"gamma-delta!","am","amma-delta!","GAMMA:DELTA"]}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			exprs := compileCalls(t, source, tc.prepared)
			target := runtime.NewRootTarget(nil, "", nil)
			ctx := runtime.NewContext(target, stdlib.GetRegistry())
			var roots []*insaneJSON.Root
			for range 2 {
				for _, event := range events {
					root, err := runCallsWithContext(t, exprs, ctx, target, event.input)
					require.NoError(t, err)
					roots = append(roots, root)
				}
			}

			for i, root := range roots {
				event := events[i%len(events)]
				require.JSONEq(t, event.wantEvent, root.EncodeToString())
			}
		})
	}
}

func TestCallFramesReuseAfterErrors(t *testing.T) {
	t.Parallel()

	const source = `
		.saved = upcase(before(.value, "-"))
		.out = join(parse_regex_all(.value, r'([a-z]+)', limit: .limit / .divisor, group: .group), ":")
	`
	general := compileCalls(t, source, false)
	prepared := compileCalls(t, source, true)
	generalTarget := runtime.NewRootTarget(nil, "", nil)
	preparedTarget := runtime.NewRootTarget(nil, "", nil)
	generalContext := runtime.NewContext(generalTarget, stdlib.GetRegistry())
	preparedContext := runtime.NewContext(preparedTarget, stdlib.GetRegistry())

	type testCase struct {
		name    string
		input   string
		wantErr string
	}

	tests := []testCase{
		{
			name:    "argument_evaluation",
			input:   `{"value":"alpha-beta!","limit":2,"divisor":0,"group":1}`,
			wantErr: "division by zero",
		},
		{
			name:    "argument_validation",
			input:   `{"value":"alpha-beta!","limit":2,"divisor":1,"group":false}`,
			wantErr: `argument "group": expected integer, got bool`,
		},
		{
			name:    "function_execution",
			input:   `{"value":"alpha-beta!","limit":2,"divisor":1,"group":2}`,
			wantErr: "group 2 is out of range",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			generalRoot, generalErr := runCallsWithContext(t, general, generalContext, generalTarget, tc.input)
			preparedRoot, preparedErr := runCallsWithContext(t, prepared, preparedContext, preparedTarget, tc.input)
			require.ErrorContains(t, generalErr, tc.wantErr)
			require.EqualError(t, preparedErr, generalErr.Error())
			require.JSONEq(t, generalRoot.EncodeToString(), preparedRoot.EncodeToString())
			require.Equal(t, "ALPHA", generalRoot.Dig("saved").AsString())
			require.Nil(t, generalRoot.Dig("out"))
			failedEvent := generalRoot.EncodeToString()

			const input = `{"value":"gamma-delta!","limit":2,"divisor":1,"group":1}`
			const want = `{"value":"gamma-delta!","limit":2,"divisor":1,"group":1,"saved":"GAMMA","out":"gamma:delta"}`
			nextGeneral, generalErr := runCallsWithContext(t, general, generalContext, generalTarget, input)
			nextPrepared, preparedErr := runCallsWithContext(t, prepared, preparedContext, preparedTarget, input)
			require.NoError(t, generalErr)
			require.NoError(t, preparedErr)
			require.JSONEq(t, want, nextGeneral.EncodeToString())
			require.JSONEq(t, want, nextPrepared.EncodeToString())
			require.JSONEq(t, failedEvent, generalRoot.EncodeToString())
			require.JSONEq(t, failedEvent, preparedRoot.EncodeToString())
		})
	}
}

func TestCallFramesSharedProgramIndependentContexts(t *testing.T) {
	t.Parallel()

	const source = `
		.first = parse_regex_all(.value, r'\d+', limit: 1, group: 0)
		.out = join([
			upcase(before(.value, "-tail")),
			join(parse_regex_all(.value, r'\d+'), ":"),
			slice(.value, 0, end: 1)
		], "/")
	`

	type testCase struct {
		name     string
		prepared bool
	}

	tests := []testCase{
		{
			name:     "general",
			prepared: false,
		},
		{
			name:     "prepared",
			prepared: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			exprs := compileCalls(t, source, tc.prepared)
			for worker := range 8 {
				t.Run(fmt.Sprintf("worker_%d", worker), func(t *testing.T) {
					t.Parallel()

					target := runtime.NewRootTarget(nil, "", nil)
					ctx := runtime.NewContext(target, stdlib.GetRegistry())
					var roots []*insaneJSON.Root
					var outputs []string
					for event := range 12 {
						input := fmt.Sprintf(`{"value":"worker%d-event%d-tail"}`, worker, event)
						root, err := runCallsWithContext(t, exprs, ctx, target, input)
						require.NoError(t, err)
						want := fmt.Sprintf(`{"value":"worker%[1]d-event%[2]d-tail","first":["%[1]d"],"out":"WORKER%[1]d-EVENT%[2]d/%[1]d:%[2]d/w"}`, worker, event)
						require.JSONEq(t, want, root.EncodeToString())
						roots = append(roots, root)
						outputs = append(outputs, want)
					}
					for i, root := range roots {
						require.JSONEq(t, outputs[i], root.EncodeToString())
					}
				})
			}
		})
	}
}

func TestLocalIndexWritesPreserveSnapshots(t *testing.T) {
	t.Parallel()

	type testCase struct {
		name   string
		source string
		want   string
		err    string
	}
	tests := []testCase{
		{
			name: "array shared after the first write",
			source: `a = [10, 20]
				a[0] = 11
				b = a
				a[1] = 21
				a[0] = 12
				b[1] = 22
				.out = [a, b]`,
			want: `{"out":[[12,21],[11,22]]}`,
		},
		{
			name: "object stored in a nested literal",
			source: `a = {}
				a["k"] = 1
				b = {items: [a]}
				a["k"] = 2
				.out = [a, b]`,
			want: `{"out":[{"k":2},{"items":[{"k":1}]}]}`,
		},
		{
			name: "lookup shares a folded table and a private default",
			source: `table = {key: [0, 0]}
				a = lookup("key", table)
				a[0] = 1
				b = lookup("missing", table, default: a)
				a[1] = 2
				.out = [table, a, b]`,
			want: `{"out":[{"key":[0,0]},[1,2],[1,0]]}`,
		},
		{
			name: "active loop sees the original elements",
			source: `a = [10, 20]
				a[0] = 11
				seen = [null, null]
				for i, item in a {
					seen[i] = item
					a[1] = 99
				}
				.out = [seen, a]`,
			want: `{"out":[[11,20],[11,99]]}`,
		},
		{
			name: "right hand side retains the old array",
			source: `a = [0, 1]
				a[0] = 2
				a[1] = a
				a[0] = 3
				.out = [a[0], a[1][0]]`,
			want: `{"out":[3,2]}`,
		},
		{
			name: "right hand side rebinds the target before indexing",
			source: `a = [0, 0]
				a[0] = 1
				a[0] = (a = [9, 10])[1]
				.out = a`,
			want: `{"out":[10,10]}`,
		},
		{
			name: "index publishes an alias",
			source: `a = [0, 0]
				a[0] = 1
				a[(b = a)[0]] = 9
				.out = [a, b]`,
			want: `{"out":[[1,9],[1,0]]}`,
		},
		{
			name: "nested indexed write keeps the outer base",
			source: `a = [0, 0]
				a[1] = 7
				a[(a[0] = 1)] = 9
				.out = a`,
			want: `{"out":[0,9]}`,
		},
		{
			name: "read keeps its base while its index writes",
			source: `a = [0, 0]
				a[0] = 1
				.read = a[(a[1] = 1)]
				.out = a`,
			want: `{"read":0,"out":[1,1]}`,
		},
		{
			name:   "undefined target",
			source: `missing[0] = 1`,
			want:   `{}`,
			err:    "cannot use integer index on null",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkPreparedCalls(t, tc.source, `{}`, tc.want, tc.err)
		})
	}
}

func TestLocalIndexWritesReusePrivateCopies(t *testing.T) {
	t.Parallel()

	ctx := runtime.NewContext(nil, stdlib.GetRegistry())
	eval := func(source string) {
		t.Helper()
		for _, expr := range compileCalls(t, source, true) {
			_, err := expr.Eval(ctx)
			require.NoError(t, err)
		}
	}
	eval(`a = [0, 0]
		m = {}
		a[0] = 10
		m.first = 20`)
	array, owned := ctx.VarForIndex("a")
	require.True(t, owned)
	object, owned := ctx.VarForIndex("m")
	require.True(t, owned)
	eval(`a[-1] = a[0] + 1
		m.next = m.first + 1`)
	require.Equal(t, core.IntegerValue{V: 11}, array.(core.ArrayValue).V[1])
	require.Equal(t, core.IntegerValue{V: 21}, object.(core.ObjectValue).V["next"])

	eval(`b = a
		n = m
		a[1] = 12
		m.next = 22`)
	require.Equal(t, core.IntegerValue{V: 11}, array.(core.ArrayValue).V[1])
	require.Equal(t, core.IntegerValue{V: 21}, object.(core.ObjectValue).V["next"])
}
