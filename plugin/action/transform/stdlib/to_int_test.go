package stdlib

import (
	"testing"

	"github.com/ozontech/file.d/plugin/action/transform/core"
	"github.com/stretchr/testify/assert"
)

func TestToInt(t *testing.T) {
	t.Parallel()

	call := func(args map[string]core.Value) (int64, error) {
		got, err := toInt{}.Call(args)
		return got.(core.IntegerValue).V, err
	}

	tests := []struct {
		name    string
		args    map[string]core.Value
		want    int64
		wantErr bool
	}{
		{
			name: "valid_value_1",
			args: map[string]core.Value{
				"value": core.StringValue{V: "100"},
			},
			want: 100,
		},
		{
			name: "valid_value_2",
			args: map[string]core.Value{
				"value": core.StringValue{V: "-100"},
			},
			want: -100,
		},
		{
			name: "valid_value_default",
			args: map[string]core.Value{
				"value":   core.StringValue{V: "100"},
				"default": core.IntegerValue{V: 200},
			},
			want: 100,
		},
		{
			name: "empty_value",
			args: map[string]core.Value{
				"value": core.StringValue{V: ""},
			},
			wantErr: true,
		},
		{
			name: "empty_value_default",
			args: map[string]core.Value{
				"value":   core.StringValue{V: ""},
				"default": core.IntegerValue{V: 200},
			},
			want: 200,
		},
		{
			name: "invalid_value",
			args: map[string]core.Value{
				"value": core.StringValue{V: "1oo"},
			},
			wantErr: true,
		},
		{
			name: "invalid_value_default",
			args: map[string]core.Value{
				"value":   core.StringValue{V: "1oo"},
				"default": core.IntegerValue{V: 200},
			},
			want: 200,
		},
		{
			name: "invalid_value_default_null",
			args: map[string]core.Value{
				"value":   core.StringValue{V: "1oo"},
				"default": core.NullValue{},
			},
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, gotErr := call(tc.args)
			if tc.wantErr {
				assert.Error(t, gotErr)
				return
			}
			assert.Equal(t, tc.want, got)
		})
	}
}
