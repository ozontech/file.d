package substitution

import (
	"bytes"
	"encoding/json"
	"fmt"
)

type ReplaceFilter struct {
	old   []byte
	new   []byte
	count int
}

func (f *ReplaceFilter) Apply(src []byte, _ []byte) []byte {
	return bytes.Replace(src, f.old, f.new, f.count)
}

func (f *ReplaceFilter) setBuffer(buf []byte) {}

func (f *ReplaceFilter) compareArgs(args []any) error {
	return compareReplaceArgs(f, args, false)
}

func parseReplaceFilter(data string, offset int, isAll bool) (FieldFilter, int, error) {
	expArgsCnt := 3
	prefix := replaceFilterPrefix
	if isAll {
		expArgsCnt = 2
		prefix = replaceAllFilterPrefix
	}
	filterName := prefix[:len(prefix)-1]

	filterEndPos := -1
	args, argsEndPos, err := parseFilterArgs(data[len(prefix):])
	if err != nil {
		return nil, filterEndPos, fmt.Errorf("failed to parse %q filter args: %w", filterName, err)
	}
	filterEndPos = argsEndPos + len(prefix) + offset
	if len(args) != expArgsCnt {
		return nil, filterEndPos, fmt.Errorf("invalid args for %q filter, exptected %d, got %d", filterName, expArgsCnt, len(args))
	}
	var (
		o, n  string
		count int
	)
	if err := json.Unmarshal([]byte(args[0]), &o); err != nil {
		return nil, filterEndPos, fmt.Errorf("failed to parse %q filter 'old': %w", filterName, err)
	}
	if o == "" {
		return nil, filterEndPos, fmt.Errorf("%q filter 'old' must not be empty", filterName)
	}
	if err := json.Unmarshal([]byte(args[1]), &n); err != nil {
		return nil, filterEndPos, fmt.Errorf("failed to parse %q filter 'new': %w", filterName, err)
	}
	if isAll {
		return &ReplaceAllFilter{
			f: newReplaceFiler([]byte(o), []byte(n), -1),
		}, filterEndPos, nil
	}
	if err := json.Unmarshal([]byte(args[2]), &count); err != nil {
		return nil, filterEndPos, fmt.Errorf("failed to parse %q filter 'count': %w", filterName, err)
	}

	return newReplaceFiler([]byte(o), []byte(n), count), filterEndPos, nil
}

func newReplaceFiler(o, n []byte, count int) *ReplaceFilter {
	return &ReplaceFilter{
		old:   o,
		new:   n,
		count: count,
	}
}

func compareReplaceArgs(f *ReplaceFilter, args []any, isAll bool) error {
	err := func(msg string) error {
		f := "replace"
		if isAll {
			f = "replace_all"
		}
		return fmt.Errorf("wrong %q filter %s", f, msg)
	}

	wantArgsCnt := 3
	if isAll {
		wantArgsCnt = 2
	}
	if len(args) != wantArgsCnt {
		return err(fmt.Sprintf("amount of args, want=%d got=%d", wantArgsCnt, len(args)))
	}

	wantOld := args[0].(string)
	gotOld := string(f.old)
	if wantOld != gotOld {
		return err(fmt.Sprintf(`"old", want=%v got=%v`, wantOld, gotOld))
	}
	wantNew := args[1].(string)
	gotNew := string(f.new)
	if wantNew != gotNew {
		return err(fmt.Sprintf(`"new", want=%v got=%v`, wantNew, gotNew))
	}
	if !isAll {
		wantCount := args[2].(int)
		gotCount := f.count
		if wantCount != gotCount {
			return err(fmt.Sprintf(`"count", want=%v got=%v`, wantCount, gotCount))
		}
	}
	return nil
}
