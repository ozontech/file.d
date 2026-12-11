package compiler

import (
	"testing"

	"github.com/ozontech/file.d/plugin/action/transform/core"
	"github.com/stretchr/testify/require"
)

func TestPrepareStaticPathAllocations(t *testing.T) {
	paths := []string{
		`.`,
		`.message`,
		`.user.name`,
		`.["user.name"]`,
		`.items[0][-1]["key"]`,
		`.items[1 + 2]`,
		`%label`,
	}
	for _, source := range paths {
		t.Run(source, func(t *testing.T) {
			general := compileCalls(t, source, false)[0].(*core.PathExpr)
			want, err := general.ResolvePath(nil)
			require.NoError(t, err)

			prepared := compileCalls(t, source, true)[0].(*core.PathExpr)
			var got core.Path
			allocs := testing.AllocsPerRun(100, func() {
				got, err = prepared.ResolvePath(nil)
			})
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.Zero(t, allocs)
		})
	}
}

func TestPreparedPathsAcrossEvents(t *testing.T) {
	const source = `
		%label = "seen"
		rename(.items[-1].old, .items[-1].new)
		.first = exists(.items[0].new)
		.selected = .items[.index].new
		.label = %label
		del .discard
	`
	programs := [][]core.Expr{
		compileCalls(t, source, false),
		compileCalls(t, source, true),
	}

	type testCase struct {
		name  string
		input string
		want  string
	}
	tests := []testCase{
		{
			name:  "one element with explicit null",
			input: `{"index":0,"items":[{"old":null}],"discard":1}`,
			want:  `{"index":0,"items":[{"new":null}],"first":true,"selected":null,"label":"seen"}`,
		},
		{
			name:  "two elements with distinct fields",
			input: `{"index":1,"items":[{"old":"keep"},{"old":"move"}],"discard":1}`,
			want:  `{"index":1,"items":[{"old":"keep"},{"new":"move"}],"first":false,"selected":"move","label":"seen"}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for _, program := range programs {
				for range 3 {
					_, event, err := runCalls(t, program, tt.input)
					require.NoError(t, err)
					require.JSONEq(t, tt.want, event)
				}
			}
		})
	}
}
