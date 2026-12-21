package substitution

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
)

type splitJoinStep struct {
	delimiter   []byte
	last, after bool
}

// SplitJoinFilter selects a substring of a field or of each item in a list.
type SplitJoinFilter struct {
	itemSeparator []byte
	steps         []splitJoinStep
}

func (f *SplitJoinFilter) canMerge(next *SplitJoinFilter) bool {
	sep := f.itemSeparator
	if len(sep) == 0 || !bytes.Equal(sep, next.itemSeparator) {
		return false
	}
	// Shortening an item can shift a separator that overlaps itself.
	// For example, joining "a;" and "b" with ";;" splits back into "a" and ";b".
	for i := 1; i < len(sep); i++ {
		if bytes.HasPrefix(sep, sep[i:]) {
			return false
		}
	}
	return true
}

func (s *splitJoinStep) selectPart(src []byte, list bool) []byte {
	var i int
	if s.last {
		i = bytes.LastIndex(src, s.delimiter)
	} else {
		i = bytes.Index(src, s.delimiter)
	}
	if i < 0 {
		return nil
	}
	left, right := src[:i], src[i+len(s.delimiter):]
	if list {
		left, right = bytes.TrimSpace(left), bytes.TrimSpace(right)
		if len(left) == 0 || len(right) == 0 {
			return nil
		}
	}
	if s.after {
		return right
	}
	return left
}

func (f *SplitJoinFilter) Apply(src, dst []byte) []byte {
	dst = dst[:0]
	if len(f.itemSeparator) == 0 {
		return append(dst, f.steps[0].selectPart(src, false)...)
	}
	// Each output is a substring of the input item. Writing in place
	// cannot overwrite an unread item when the separator stays the same.
	for item := range bytes.SplitSeq(src, f.itemSeparator) {
		for i := range f.steps {
			item = f.steps[i].selectPart(item, true)
			if len(item) == 0 {
				return dst[:0]
			}
		}
		if len(dst) > 0 {
			dst = append(dst, f.itemSeparator...)
		}
		dst = append(dst, item...)
	}
	return dst
}

func (f *SplitJoinFilter) setBuffer([]byte) {}

func (f *SplitJoinFilter) compareArgs(want []any) error {
	got := make([]any, 0, 3*len(f.steps))
	for _, step := range f.steps {
		mode := "before"
		if step.after {
			mode = "after"
		}
		if step.last {
			mode += "_last"
		}
		got = append(got, mode, string(step.delimiter))
		if len(f.itemSeparator) > 0 {
			got = append(got, string(f.itemSeparator))
		}
	}
	if !slices.Equal(got, want) {
		return fmt.Errorf("wrong split_join filter arguments, want=%v got=%v", want, got)
	}
	return nil
}

func parseSplitJoinFilter(data string, offset int) (FieldFilter, int, error) {
	args, argsEndPos, err := parseFilterArgs(data[len(splitJoinFilterPrefix):])
	if err != nil {
		return nil, -1, fmt.Errorf("failed to parse split_join filter args: %w", err)
	}
	filterEndPos := argsEndPos + len(splitJoinFilterPrefix) + offset
	if len(args) < 2 || len(args) > 3 {
		return nil, filterEndPos, fmt.Errorf("expected 2 or 3 split_join arguments, got %d", len(args))
	}
	var values [3]string
	for i, arg := range args {
		if err := json.Unmarshal([]byte(arg), &values[i]); err != nil || values[i] == "" {
			return nil, filterEndPos, fmt.Errorf("split_join argument %d must be a non-empty string", i+1)
		}
	}
	step := splitJoinStep{delimiter: []byte(values[1])}
	switch values[0] {
	case "before":
	case "after":
		step.after = true
	case "before_last":
		step.last = true
	case "after_last":
		step.last = true
		step.after = true
	default:
		return nil, filterEndPos, fmt.Errorf("unknown split_join mode %q", values[0])
	}
	return &SplitJoinFilter{
		itemSeparator: []byte(values[2]),
		steps:         []splitJoinStep{step},
	}, filterEndPos, nil
}
