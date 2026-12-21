package substitution

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

var lg = zap.NewExample()

func TestParseSubstitution(t *testing.T) {
	type testCase struct {
		name         string
		substitution string
		data         [][]string
		filters      [][][]any
		wantErr      bool
	}
	tests := []testCase{
		{
			name:         "no_filter_no_field",
			substitution: `just value`,
			data: [][]string{
				{"just value"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_only_field",
			substitution: `${prediction.days}`,
			data: [][]string{
				{"prediction", "days"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_field",
			substitution: `days till world end ${prediction.days}. so what?`,
			data: [][]string{
				{"days till world end "},
				{"prediction", "days"},
				{". so what?"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_two_fields",
			substitution: `${a.b} - ${c.d}`,
			data: [][]string{
				{"a", "b"},
				{" - "},
				{"c", "d"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_two_fields_with_curly_brackets",
			substitution: `{ ${a.b} : ${c.d} }`,
			data: [][]string{
				{"{ "},
				{"a", "b"},
				{" : "},
				{"c", "d"},
				{" }"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_two_fields_with_pipe",
			substitution: `${a.b} | ${c.d}`,
			data: [][]string{
				{"a", "b"},
				{" | "},
				{"c", "d"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_field_no_ending",
			substitution: `days till world end ${prediction.days}`,
			data: [][]string{
				{"days till world end "},
				{"prediction", "days"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_no_field_parse_escape",
			substitution: `days till world end $$100`,
			data: [][]string{
				{"days till world end $100"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_no_field_parse_no_escape",
			substitution: `days till world end $100`,
			data: [][]string{
				{"days till world end $100"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_no_field_parse_no_escape_2",
			substitution: `days till world end $100$`,
			data: [][]string{
				{"days till world end $100$"},
			},
			wantErr: false,
		},
		{
			name:         "no_filter_no_field_parse_dollar",
			substitution: `$`,
			data: [][]string{
				{"$"},
			},
			wantErr: false,
		},
		{
			name:         "empty_string",
			substitution: ``,
			data:         [][]string{},
			wantErr:      false,
		},
		{
			name:         "with_one_filter",
			substitution: `days till world end ${prediction.days|re("(\\d),(test.+)",-1,[1,2]," , ")}. so what?`,
			data: [][]string{
				{"days till world end "},
				{"prediction", "days"},
				{". so what?"},
			},
			filters: [][][]any{
				nil,
				{
					{
						"(\\d),(test.+)",
						-1,
						[]int{1, 2},
						" , ",
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "with_filter_two_fields_and_pipe",
			substitution: `${a.b|trim("all","\\n")} | ${c.d|trim("all","\\n")}`,
			data: [][]string{
				{"a", "b"},
				{" | "},
				{"c", "d"},
			},
			filters: [][][]any{
				{
					{
						trimModeAll,
						"\\n",
					},
				},
				nil,
				{
					{
						trimModeAll,
						"\\n",
					},
				},
			},
			wantErr: false,
		},
		{
			name:         "with_two_filters",
			substitution: `days till world end ${prediction.days|re("(\\d),(test.+)",-1,[1,2]," , ") | re("(test2\\.subtest)",-1, [1], "-||-")}. so what?`,
			data: [][]string{
				{"days till world end "},
				{"prediction", "days"},
				{". so what?"},
			},
			filters: [][][]any{
				nil,
				{
					{
						"(\\d),(test.+)",
						-1,
						[]int{1, 2},
						" , ",
					},
					{
						"(test2\\.subtest)",
						-1,
						[]int{1},
						"-||-",
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "with_two_substitutions_one_filter",
			substitution: `days till world end ${prediction.days|re("(\\d),(test.+)",-1,[1,2]," , ")}. Hello, ${name|re("(\\w+)",1,[1],",",true)}`,
			data: [][]string{
				{"days till world end "},
				{"prediction", "days"},
				{". Hello, "},
				{"name"},
			},
			filters: [][][]any{
				nil,
				{
					{
						"(\\d),(test.+)",
						-1,
						[]int{1, 2},
						" , ",
					},
				},
				nil,
				{
					{
						"(\\w+)",
						1,
						[]int{1},
						",",
						true,
					},
				},
			},
			wantErr: false,
		},
		{
			name:         "err_invalid_field",
			substitution: `days till world end ${prediction.days. so what?`,
			wantErr:      true,
		},
		{
			name:         "err_invalid_filter",
			substitution: `test ${field|abcd()} test2`,
			wantErr:      true,
		},
		{
			name:         "err_re_filter_args_empty",
			substitution: `test ${field|re()} test2`,
			wantErr:      true,
		},
		{
			name:         "err_re_filter_invalid_args_count_min",
			substitution: `test ${field|re("invalid", -1, [1,2])} test2`,
			wantErr:      true,
		},
		{
			name:         "err_re_filter_invalid_args_count_max",
			substitution: `test ${field|re("invalid", -1, [1,2], "|", 1, 2)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_re_filter_invalid_args_invalid_first_arg",
			substitution: `test ${field|re('(invalid)',-1,[1,],"|")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_re_filter_invalid_args_invalid_second_arg",
			substitution: `test ${field|re("(invalid)","abcd",[1,],"|")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_re_filter_invalid_args_invalid_third_arg",
			substitution: `test ${field|re("invalid",-1,[invalid],"|")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_re_filter_invalid_args_invalid_fourth_arg",
			substitution: `test ${field|re("(invalid)",-1,[1],'invalid')} test2`,
			wantErr:      true,
		},
		{
			name:         "err_re_filter_invalid_args_invalid_fifth_arg",
			substitution: `test ${field|re("(invalid)",-1,[1],"|",100)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_invalid_args_no_last_bracket",
			substitution: `test ${field|re('invalid'} test2`,
			wantErr:      true,
		},
		{
			name:         "err_invalid_args_bracket_not_closed",
			substitution: `test ${field|re('invalid', -1, [(1,2, "|")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_invalid_args_invalid_bracket_sequence",
			substitution: `test ${field|re('invalid', -1, [1,2, "|")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_invalid_args_invalid_bracket_sequence2",
			substitution: `test ${field|re('invalid', -1, [(1,2], "|")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_invalid_args_no_closing_quotes",
			substitution: `test ${field|re("invalid", -1, [1,2], "|)} test2`,
			wantErr:      true,
		},
		{
			name:         "trim_filter_ok",
			substitution: `test ${field|trim("all","\\n")} test2`,
			data: [][]string{
				{"test "},
				{"field"},
				{" test2"},
			},
			filters: [][][]any{
				nil,
				{
					{
						trimModeAll,
						"\\n",
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "err_trim_filter_args_empty",
			substitution: `test ${field|trim()} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_filter_invalid_args_count_1",
			substitution: `test ${field|trim("all")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_filter_invalid_args_count_2",
			substitution: `test ${field|trim("all","\\n",123)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_filter_first_arg_1",
			substitution: `test ${field|trim("invalid","\\n")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_filter_first_arg_2",
			substitution: `test ${field|trim('invalid',"\\n")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_filter_invalid_second_arg",
			substitution: `test ${field|trim("all",'invalid')} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_filter_empty_cutset_all",
			substitution: `test ${field|trim("all","")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_filter_empty_cutset_left",
			substitution: `test ${field|trim("left","")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_filter_empty_cutset_right",
			substitution: `test ${field|trim("right","")} test2`,
			wantErr:      true,
		},
		{
			name:         "trim_to_filter_ok",
			substitution: `test ${field|trim_to("left","{")} test2`,
			data: [][]string{
				{"test "},
				{"field"},
				{" test2"},
			},
			filters: [][][]any{
				nil,
				{
					{
						trimModeLeft,
						"{",
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "trim_to_filter_with_optional_ok",
			substitution: `test ${field|trim_to("left","{",true)} test2`,
			data: [][]string{
				{"test "},
				{"field"},
				{" test2"},
			},
			filters: [][][]any{
				nil,
				{
					{
						trimModeLeft,
						"{",
						true,
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "err_trim_to_filter_args_empty",
			substitution: `test ${field|trim_to()} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_to_filter_invalid_args_count_1",
			substitution: `test ${field|trim_to("all")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_to_filter_invalid_args_count_2",
			substitution: `test ${field|trim_to("all","{",true,"asd")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_to_filter_invalid_first_arg_1",
			substitution: `test ${field|trim_to("invalid","}")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_to_filter_invalid_first_arg_2",
			substitution: `test ${field|trim_to('invalid',"}")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_to_filter_invalid_second_arg",
			substitution: `test ${field|trim_to("all",'invalid')} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_to_filter_invalid_third_arg",
			substitution: `test ${field|trim_to("all","test","asd")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_trim_to_filter_empty_cutset",
			substitution: `test ${field|trim_to("all","")} test2`,
			wantErr:      true,
		},
		{
			name:         "cut_filter_ok",
			substitution: `test ${field|cut("first",5)} test2`,
			data: [][]string{
				{"test "},
				{"field"},
				{" test2"},
			},
			filters: [][][]any{
				nil,
				{
					{
						cutModeFirst,
						5,
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "err_cut_filter_args_empty",
			substitution: `test ${field|cut()} test2`,
			wantErr:      true,
		},
		{
			name:         "err_cut_filter_invalid_args_count_1",
			substitution: `test ${field|cut("last")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_cut_filter_invalid_args_count_2",
			substitution: `test ${field|cut("last",10,11)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_cut_filter_invalid_first_arg_1",
			substitution: `test ${field|cut("invalid",10)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_cut_filter_invalid_first_arg_2",
			substitution: `test ${field|cut(true,10)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_cut_filter_invalid_second_arg_1",
			substitution: `test ${field|cut("first",true)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_cut_filter_invalid_second_arg_2",
			substitution: `test ${field|cut("first",-10)} test2`,
			wantErr:      true,
		},
		{
			name:         "split_join_chain",
			substitution: `${field|split_join("after", "[") | split_join("before", "]")|split_join("before", "=", ", ") | split_join("after_last", "-", ", ")|split_join("after", ":", ",")}`,
			data:         [][]string{{"field"}},
			filters: [][][]any{
				{
					{"after", "["},
					{"before", "]"},
					{"before", "=", ", ", "after_last", "-", ", "},
					{"after", ":", ","},
				},
			},
		},
		{
			name:         "err_split_join_missing_arguments",
			substitution: `${field|split_join(}`,
			wantErr:      true,
		},
		{
			name:         "err_split_join_unquoted_closing_bracket",
			substitution: `${field|split_join("before", ])}`,
			wantErr:      true,
		},
		{
			name:         "err_split_join_missing_delimiter",
			substitution: `${field|split_join("before")}`,
			wantErr:      true,
		},
		{
			name:         "err_split_join_extra_argument",
			substitution: `${field|split_join("before", "=", ",", ";")}`,
			wantErr:      true,
		},
		{
			name:         "err_split_join_invalid_mode",
			substitution: `${field|split_join("last", "=")}`,
			wantErr:      true,
		},
		{
			name:         "err_split_join_empty_delimiter",
			substitution: `${field|split_join("after", "")}`,
			wantErr:      true,
		},
		{
			name:         "err_split_join_empty_item_separator",
			substitution: `${field|split_join("after", "=", "")}`,
			wantErr:      true,
		},
		{
			name:         "err_split_join_non_string_argument",
			substitution: `${field|split_join("before", 1)}`,
			wantErr:      true,
		},
		{
			name:         "replace_filter_ok",
			substitution: `test ${field|replace("old","new",2)} test2`,
			data: [][]string{
				{"test "},
				{"field"},
				{" test2"},
			},
			filters: [][][]any{
				nil,
				{
					{
						"old",
						"new",
						2,
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "replace_filter_empty_new_ok",
			substitution: `test ${field|replace("old","",2)} test2`,
			data: [][]string{
				{"test "},
				{"field"},
				{" test2"},
			},
			filters: [][][]any{
				nil,
				{
					{
						"old",
						"",
						2,
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "err_replace_filter_args_empty",
			substitution: `test ${field|replace()} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_filter_invalid_args_count_1",
			substitution: `test ${field|replace("old")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_filter_invalid_args_count_2",
			substitution: `test ${field|replace("old","new",2,123)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_filter_invalid_first_arg",
			substitution: `test ${field|replace(1,"new",2)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_filter_empty_first_arg",
			substitution: `test ${field|replace("","new",2)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_filter_invalid_second_arg",
			substitution: `test ${field|replace("old",1,2)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_filter_invalid_third_arg",
			substitution: `test ${field|replace("old","new","not_num")} test2`,
			wantErr:      true,
		},
		{
			name:         "replace_all_filter_ok",
			substitution: `test ${field|replace_all("old","new")} test2`,
			data: [][]string{
				{"test "},
				{"field"},
				{" test2"},
			},
			filters: [][][]any{
				nil,
				{
					{
						"old",
						"new",
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "replace_all_filter_empty_new_ok",
			substitution: `test ${field|replace_all("old","")} test2`,
			data: [][]string{
				{"test "},
				{"field"},
				{" test2"},
			},
			filters: [][][]any{
				nil,
				{
					{
						"old",
						"",
					},
				},
				nil,
			},
			wantErr: false,
		},
		{
			name:         "err_replace_all_filter_args_empty",
			substitution: `test ${field|replace_all()} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_all_filter_invalid_args_count_1",
			substitution: `test ${field|replace_all("old")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_all_filter_invalid_args_count_2",
			substitution: `test ${field|replace_all("old","new",1)} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_all_filter_invalid_first_arg",
			substitution: `test ${field|replace_all(1,"new")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_all_filter_empty_first_arg",
			substitution: `test ${field|replace_all("","new")} test2`,
			wantErr:      true,
		},
		{
			name:         "err_replace_all_filter_invalid_second_arg",
			substitution: `test ${field|replace_all("old",1)} test2`,
			wantErr:      true,
		},
		{
			name:         "test_many_special_symbols",
			substitution: `test1 $ test2 $$ test3 $ test4`,
			data: [][]string{
				{"test1 $ test2 $ test3 $ test4"},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result, err := ParseSubstitution(tt.substitution, nil, lg)
			require.Equal(t, tt.wantErr, err != nil, "no error was expected")
			if tt.wantErr {
				return
			}
			assert.Equal(t, len(tt.data), len(result), "invalid substitution ops len")
			for j := range tt.data {
				assert.Equal(t, len(tt.data[j]), len(result[j].Data), "invalid data len")
				for k := range tt.data[j] {
					assert.Equal(t, tt.data[j][k], result[j].Data[k], "wrong data for")
				}
				if len(tt.filters) == 0 || len(tt.filters[j]) == 0 {
					assert.Nil(t, result[j].Filters)
				} else {
					assert.Equal(t, len(tt.filters[j]), len(result[j].Filters), "invalid filters len")
					for k := range tt.filters[j] {
						assert.NoError(t, result[j].Filters[k].compareArgs(tt.filters[j][k]), "wrong args for filter")
					}
				}
			}
		})
	}
}

func TestFilterApply(t *testing.T) {
	type testCase struct {
		name         string
		substitution string
		data         string
		want         string
	}
	tests := []testCase{
		{
			name:         "ok_single_re_filter",
			substitution: `${field|re("(re\\d)",-1,[1],"|")}`,
			data:         `this is some text re1 end`,
			want:         "re1",
		},
		{
			name:         "ok_two_re_filters",
			substitution: `${field|re("(.*)",-1,[1],"|")|re("(\\d\\.)",-1,[1],"|")}`,
			data:         `1.2.3.4.5.`,
			want:         "1.|2.|3.|4.|5.",
		},
		{
			name:         "ok_single_re_filter_2",
			substitution: `${field|re("(re\\d)",2,[1],"|")}`,
			data:         `this is some text re1 re2 re3 re4 end`,
			want:         "re1|re2",
		},
		{
			name:         "ok_re_filter_empty_on_not_matched_false",
			substitution: `${field|re("(re\\d)",1,[1],"|")}`,
			data:         `this is some text`,
			want:         "this is some text",
		},
		{
			name:         "ok_re_filter_empty_on_not_matched_true",
			substitution: `${field|re("(re\\d)",1,[1],"|",true)}`,
			data:         `this is some text`,
			want:         "",
		},
		{
			name:         "ok_single_trim_filter_trim_all",
			substitution: `${field|trim("all","\\n")}`,
			data:         `\n{"message":"test"}\n`,
			want:         `{"message":"test"}`,
		},
		{
			name:         "ok_single_trim_filter_trim_left",
			substitution: `${field|trim("left","\\n")}`,
			data:         `\n{"message":"test"}\n`,
			want:         `{"message":"test"}\n`,
		},
		{
			name:         "ok_single_trim_filter_trim_right",
			substitution: `${field|trim("right","\\n")}`,
			data:         `\n{"message":"test"}\n`,
			want:         `\n{"message":"test"}`,
		},
		{
			name:         "ok_single_trim_to_filter_trim_all",
			substitution: `${field|trim_to("all","\"")}`,
			data:         `some data "quoted" some another data`,
			want:         `"quoted"`,
		},
		{
			name:         "ok_two_trim_to_filters",
			substitution: `${field|trim_to("left","{")|trim_to("right","}")}`,
			data:         `some data {"message":"test"} some data`,
			want:         `{"message":"test"}`,
		},
		{
			name:         "ok_trim_to_right_multibyte_delimiter",
			substitution: `${field|trim_to("right","END")}`,
			data:         `first END second END trailing`,
			want:         `first END second END`,
		},
		{
			name:         "ok_trim_to_all_multibyte_delimiter",
			substitution: `${field|trim_to("all","END")}`,
			data:         `leading END message END trailing`,
			want:         `END message END`,
		},
		{
			name:         "ok_trim_to_left_multibyte_delimiter",
			substitution: `${field|trim_to("left","END")}`,
			data:         `leading END message END trailing`,
			want:         `END message END trailing`,
		},
		{
			name:         "ok_trim_to_right_unicode_delimiter",
			substitution: `${field|trim_to("right","界")}`,
			data:         `hello界 trailing`,
			want:         `hello界`,
		},
		{
			name:         "ok_trim_to_right_missing_delimiter",
			substitution: `${field|trim_to("right","END")}`,
			data:         `message`,
			want:         `message`,
		},
		{
			name:         "ok_trim_to_empty_input",
			substitution: `${field|trim_to("right","END")}`,
			data:         ``,
			want:         ``,
		},
		{
			name:         "ok_trim_to_all_include_cutset",
			substitution: `${field|trim_to("all","END",true)}`,
			data:         `leading END message END trailing`,
			want:         ` message `,
		},
		{
			name:         "ok_trim_to_all_include_cutset_not_found",
			substitution: `${field|trim_to("all","BBB",true)}`,
			data:         `leadingAAAtrailing`,
			want:         `leadingAAAtrailing`,
		},
		{
			name:         "ok_trim_to_left_include_cutset",
			substitution: `${field|trim_to("left","END",true)}`,
			data:         `leading END message END trailing`,
			want:         ` message END trailing`,
		},
		{
			name:         "ok_trim_to_left_include_cutset_not_found",
			substitution: `${field|trim_to("left","BBB",true)}`,
			data:         `leadingAAAtrailing`,
			want:         `leadingAAAtrailing`,
		},
		{
			name:         "ok_trim_to_right_include_cutset",
			substitution: `${field|trim_to("right","END",true)}`,
			data:         `leading END message END trailing`,
			want:         `leading END message `,
		},
		{
			name:         "ok_trim_to_right_include_cutset_not_found",
			substitution: `${field|trim_to("right","BBB",true)}`,
			data:         `leadingAAAtrailing`,
			want:         `leadingAAAtrailing`,
		},
		{
			name:         "ok_trim_to_all_include_cutset_same_cutset_1",
			substitution: `${field|trim_to("all","|",true)}`,
			data:         `leading|a|b|trailing`,
			want:         `a|b`,
		},
		{
			name:         "ok_trim_to_all_include_cutset_same_cutset_2",
			substitution: `${field|trim_to("all","|",true)}`,
			data:         `leading|trailing`,
			want:         ``,
		},
		{
			name:         "ok_trim_to_all_include_cutset_same_cutset_multibyte",
			substitution: `${field|trim_to("all","AAA",true)}`,
			data:         `leadingAAAtrailing`,
			want:         ``,
		},
		{
			name:         "ok_trim_to_all_include_cutset_intersect_cutset_1",
			substitution: `${field|trim_to("all","AA",true)}`,
			data:         `leadingAAAtrailing`,
			want:         ``,
		},
		{
			name:         "ok_trim_to_all_include_cutset_intersect_cutset_2",
			substitution: `${field|trim_to("all","AA",true)}`,
			data:         `leadingAAAAtrailing`,
			want:         ``,
		},
		{
			name:         "ok_single_cut_filter_cut_first",
			substitution: `${field|cut("first",10)}`,
			data:         `some looooooooong data`,
			want:         `some loooo`,
		},
		{
			name:         "ok_single_cut_filter_cut_last",
			substitution: `${field|cut("last",10)}`,
			data:         `some looooooooong data`,
			want:         `ooong data`,
		},
		{
			name:         "ok_two_cut_filters",
			substitution: `${field|cut("first",17)|cut("last",12)}`,
			data:         `some looooooooong data`,
			want:         `looooooooong`,
		},
		{
			name:         "ok_two_cut_filters_small_data",
			substitution: `${field|cut("first",10)|cut("last",10)}`,
			data:         `some data`,
			want:         `some data`,
		},
		{
			name:         "split_join_before_literal_delimiter",
			substitution: `${field|split_join("before", ".*")}`,
			data:         "  a.*b.*c",
			want:         "  a",
		},
		{
			name:         "split_join_after",
			substitution: `${field|split_join("after", "/")}`,
			data:         "a/b/c",
			want:         "b/c",
		},
		{
			name:         "split_join_before_last",
			substitution: `${field|split_join("before_last", "::")}`,
			data:         "a::b::c",
			want:         "a::b",
		},
		{
			name:         "split_join_after_last",
			substitution: `${field|split_join("after_last", "界")}`,
			data:         "a界b界c  ",
			want:         "c  ",
		},
		{
			name:         "split_join_missing_delimiter",
			substitution: `${field|split_join("before", "=")}`,
			data:         "missing",
			want:         "",
		},
		{
			name:         "split_join_trim_list_items",
			substitution: `${field|split_join("after", "=", ";;")}`,
			data:         " service = api ;; zone = msk ",
			want:         "api;;msk",
		},
		{
			name:         "split_join_incomplete_item",
			substitution: `${field|split_join("after_last", ":", ",")}`,
			data:         "a:9092,b",
			want:         "",
		},
		{
			name:         "split_join_empty_side",
			substitution: `${field|split_join("before", "=", ",")}`,
			data:         "a=1,b=  ",
			want:         "",
		},
		{
			name:         "split_join_empty_item",
			substitution: `${field|split_join("before", "=", ",")}`,
			data:         "a=1,,b=2",
			want:         "",
		},
		{
			name:         "split_join_different_item_separators",
			substitution: `${field|split_join("before", "=", ",")|split_join("after", "-", ";")}`,
			data:         "a-b;c-d=x",
			want:         "b;d",
		},
		{
			name:         "split_join_intervening_filter",
			substitution: `${field|split_join("before", "=", ",")|cut("first", 3)|split_join("after", "-", ",")}`,
			data:         "a-b=1,c-d=2",
			want:         "b",
		},
		{
			name:         "split_join_overlapping_item_separator",
			substitution: `${field|split_join("before", "=", ";;")|split_join("before", "-", ";;")}`,
			data:         "a-1;=x;;b-2=y",
			want:         "a;;;b",
		},
		{
			name:         "ok_single_replace_filter_count",
			substitution: `${field|replace("old","",2)}`,
			data:         `old old old old old`,
			want:         `  old old old`,
		},
		{
			name:         "ok_single_replace_filter_all",
			substitution: `${field|replace("old","new",-1)}`,
			data:         `old old old old old`,
			want:         `new new new new new`,
		},
		{
			name:         "ok_two_replace_filters",
			substitution: `${field|replace("old","new",3)|replace("new","last",2)}`,
			data:         `old old old old old`,
			want:         `last last new old old`,
		},
		{
			name:         "ok_single_replace_all_filter",
			substitution: `${field|replace_all("old","new")}`,
			data:         `old old old old old`,
			want:         `new new new new new`,
		},
		{
			name:         "ok_two_replace_all_filters",
			substitution: `${field|replace_all("old","new")|replace_all("new","last")}`,
			data:         `old old old old old`,
			want:         `last last last last last`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			subOps, err := ParseSubstitution(tt.substitution, nil, lg)
			require.NoError(t, err)
			data := make([]byte, 0, len(tt.data))
			data = append(data, []byte(tt.data)...)
			for i := range subOps[0].Filters {
				data = subOps[0].Filters[i].Apply(data, data)
			}
			assert.Equal(t, tt.want, string(data))
		})
	}
}

func TestSplitJoinList(t *testing.T) {
	ops, err := ParseSubstitution(`${field|split_join("before", "=", ",")|split_join("before_last", "-", ",")}`, nil, lg)
	require.NoError(t, err)
	require.Len(t, ops[0].Filters, 1)

	src := []byte(strings.Repeat("x-y-123=555,", 99) + "orders--7=1")
	buf := make([]byte, len(src))
	var result []byte
	allocs := testing.AllocsPerRun(100, func() {
		copy(buf, src)
		result = ops[0].Filters[0].Apply(buf, buf)
	})
	assert.Equal(t, strings.Repeat("x-y,", 99)+"orders-", string(result))
	assert.Zero(t, allocs)
}
