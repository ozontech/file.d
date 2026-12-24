package substitution

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
)

// SplitJoinFilter selects text on one side of a delimiter in a field or in each list item
type SplitJoinFilter struct {
	delimiter     []byte
	itemSeparator []byte
	last          bool
	after         bool
}

func (f *SplitJoinFilter) selectPart(src []byte) []byte {
	var i int
	if f.last {
		i = bytes.LastIndex(src, f.delimiter)
	} else {
		i = bytes.Index(src, f.delimiter)
	}
	if i < 0 {
		return nil
	}
	left, right := src[:i], src[i+len(f.delimiter):]
	if len(f.itemSeparator) > 0 {
		left, right = bytes.TrimSpace(left), bytes.TrimSpace(right)
		if len(left) == 0 || len(right) == 0 {
			return nil
		}
	}
	if f.after {
		return right
	}
	return left
}

func (f *SplitJoinFilter) Apply(src, dst []byte) []byte {
	dst = dst[:0]
	if len(f.itemSeparator) == 0 {
		return append(dst, f.selectPart(src)...)
	}

	// each item shrinks and the separator stays the same, so writing
	// in place cannot overwrite unread input
	for item := range bytes.SplitSeq(src, f.itemSeparator) {
		part := f.selectPart(item)
		if len(part) == 0 {
			return dst[:0]
		}
		if len(dst) > 0 {
			dst = append(dst, f.itemSeparator...)
		}
		dst = append(dst, part...)
	}
	return dst
}

func (f *SplitJoinFilter) setBuffer([]byte) {}

func (f *SplitJoinFilter) compareArgs(want []any) error {
	mode := "before"
	if f.after {
		mode = "after"
	}
	if f.last {
		mode += "_last"
	}
	got := []any{mode, string(f.delimiter)}
	if len(f.itemSeparator) > 0 {
		got = append(got, string(f.itemSeparator))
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
	filter := &SplitJoinFilter{
		delimiter:     []byte(values[1]),
		itemSeparator: []byte(values[2]),
	}
	switch values[0] {
	case "before":
	case "after":
		filter.after = true
	case "before_last":
		filter.last = true
	case "after_last":
		filter.last = true
		filter.after = true
	default:
		return nil, filterEndPos, fmt.Errorf("unknown split_join mode %q", values[0])
	}
	return filter, filterEndPos, nil
}
