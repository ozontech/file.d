package modify

import (
	"sync"
	"testing"

	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/test"
	insaneJSON "github.com/ozontech/insane-json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestModify(t *testing.T) {
	config := test.NewConfig(&Config{
		"_skip_empty":                      "true",
		"new_field":                        "new_value",
		"my_object.field.subfield":         "${existing_field}",
		"my_object.new_field.new_subfield": "new_subfield_value",
		"not_exists":                       "${not_existing_field}",
		"from_two_fields":                  "${existing_field} | ${another_field}",
	}, nil)
	p, input, output := test.NewPipelineMock(test.NewActionPluginStaticInfo(factory, config, pipeline.MatchModeAnd, nil, false))
	wg := &sync.WaitGroup{}
	wg.Add(1)

	output.SetOutFn(func(e *pipeline.Event) {
		assert.Equal(t, "new_value", e.Root.Dig("new_field").AsString(), "wrong event field")
		assert.Equal(t, "existing_value", e.Root.Dig("my_object", "field", "subfield").AsString(), "wrong event field")
		assert.Equal(t, "new_subfield_value", e.Root.Dig("my_object", "new_field", "new_subfield").AsString(), "wrong event field")
		assert.Nil(t, e.Root.Dig("not_exists"), "wrong event field")
		assert.Equal(t, "existing_value | another_value", e.Root.Dig("from_two_fields").AsString(), "wrong event field")
		wg.Done()
	})

	input.In(0, "test.log", test.NewOffset(0), []byte(`{"existing_field":"existing_value","my_object":{"field":{"subfield":"subfield_value"}},"another_field":"another_value"}`))

	wg.Wait()
	p.Stop()
}

func TestModifySplitJoin(t *testing.T) {
	const keys = `request|split_join("after", "partitionSizes=[")|split_join("before", "]")|split_join("before", "=", ",")`
	p := new(Plugin)
	p.Start(&Config{
		"_skip_empty": "true",
		"topic":       "${" + keys + `|split_join("before_last", "-", ",")}`,
		"partition":   "${" + keys + `|split_join("after_last", "-", ",")}`,
	}, &pipeline.ActionPluginParams{Logger: zap.NewNop().Sugar()})
	defer p.Stop()

	type testCase struct {
		name  string
		input string
		want  string
	}
	tests := []testCase{
		{
			name:  "incomplete item skips both fields",
			input: `{"request":"partitionSizes=[orders-1=4,bad=3]","topic":"keep"}`,
			want:  `{"request":"partitionSizes=[orders-1=4,bad=3]","topic":"keep"}`,
		},
		{
			name:  "preserve source and extract arbitrary values",
			input: `{"request":"{partitionSizes=[orders-02=4=5, user-events-x=foo]}"}`,
			want:  `{"request":"{partitionSizes=[orders-02=4=5, user-events-x=foo]}","topic":"orders,user-events","partition":"02,x"}`,
		},
	}
	event := &pipeline.Event{Root: insaneJSON.Spawn()}
	defer insaneJSON.Release(event.Root)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, event.Root.DecodeString(tc.input))
			p.Do(event)
			assert.JSONEq(t, tc.want, event.Root.EncodeToString())
		})
	}
}

func TestModifyRegex(t *testing.T) {
	testEvents := []struct {
		in           []byte
		fieldsValues map[string]string
	}{
		{
			in: []byte(`{"existing_field":"existing_value"}`),
			fieldsValues: map[string]string{
				"new_field":          "new_value",
				"substitution_field": "existing | value",
			},
		},
		{
			in: []byte(`{"other_field":"other_value"}`),
			fieldsValues: map[string]string{
				"new_field":          "new_value",
				"substitution_field": "",
			},
		},
		{
			in: []byte(`{"existing_field":"not_matched_re"}`),
			fieldsValues: map[string]string{
				"new_field":          "new_value",
				"substitution_field": "",
			},
		},
	}

	config := test.NewConfig(&Config{
		"new_field":          "new_value",
		"substitution_field": "${existing_field|re(\"(existing).*(value)\", -1, [1,2], \" | \", true)}",
	}, nil)
	p, input, output := test.NewPipelineMock(test.NewActionPluginStaticInfo(factory, config, pipeline.MatchModeAnd, nil, false))
	wg := &sync.WaitGroup{}

	outEvents := make([]string, 0, len(testEvents))
	output.SetOutFn(func(e *pipeline.Event) {
		outEvents = append(outEvents, e.Root.EncodeToString())
		wg.Done()
	})
	wg.Add(len(testEvents))

	for _, te := range testEvents {
		input.In(0, "test.log", test.NewOffset(0), te.in)
	}

	wg.Wait()
	p.Stop()

	assert.Equal(t, len(testEvents), len(outEvents), "wrong out events count")

	root := insaneJSON.Spawn()
	defer insaneJSON.Release(root)
	for i := range len(testEvents) {
		fvs := testEvents[i].fieldsValues
		_ = root.DecodeString(outEvents[i])
		for field := range fvs {
			wantVal := fvs[field]
			gotVal := root.Dig(field).AsString()
			assert.Equal(t, wantVal, gotVal, "wrong field value")
		}
	}
}

func TestModifyTrim(t *testing.T) {
	testEvents := []struct {
		in           []byte
		fieldsValues map[string]string
	}{
		{
			in: []byte(`{"existing_field":"existing_value"}`),
			fieldsValues: map[string]string{
				"new_field":          "new_value",
				"substitution_field": "value",
			},
		},
		{
			in: []byte(`{"other_field":"other_value"}`),
			fieldsValues: map[string]string{
				"new_field":          "new_value",
				"substitution_field": "",
			},
		},
	}

	config := test.NewConfig(&Config{
		"new_field":          "new_value",
		"substitution_field": "${existing_field|trim(\"left\",\"existing_\")}",
	}, nil)
	p, input, output := test.NewPipelineMock(test.NewActionPluginStaticInfo(factory, config, pipeline.MatchModeAnd, nil, false))
	wg := &sync.WaitGroup{}

	outEvents := make([]string, 0, len(testEvents))
	output.SetOutFn(func(e *pipeline.Event) {
		outEvents = append(outEvents, e.Root.EncodeToString())
		wg.Done()
	})
	wg.Add(len(testEvents))

	for _, te := range testEvents {
		input.In(0, "test.log", test.NewOffset(0), te.in)
	}

	wg.Wait()
	p.Stop()

	assert.Equal(t, len(testEvents), len(outEvents), "wrong out events count")

	root := insaneJSON.Spawn()
	defer insaneJSON.Release(root)
	for i := 0; i < len(testEvents); i++ {
		fvs := testEvents[i].fieldsValues
		_ = root.DecodeString(outEvents[i])
		for field := range fvs {
			wantVal := fvs[field]
			gotVal := root.Dig(field).AsString()
			assert.Equal(t, wantVal, gotVal, "wrong field value")
		}
	}
}
