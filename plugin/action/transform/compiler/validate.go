package compiler

import (
	"fmt"
	"regexp"
	"time"

	"github.com/ozontech/file.d/plugin/action/transform/core"
	"github.com/ozontech/file.d/plugin/action/transform/stdlib"
)

// ValidateCalls walks the AST and checks that every function call refers to
// a function that exists in the registry.
// This is a lightweight static check - argument types are validated at runtime
//
// The walk also prepares nodes in place, so it must run before the program is
// evaluated: regex literals are compiled, timestamp literals are parsed, and
// constant sub-expressions are folded into core.ConstExpr (see fold.go).
func ValidateCalls(exprs []core.Expr, registry *stdlib.Registry) error {
	return (&validator{registry: registry}).validateAll(exprs)
}

// Prepare validates and folds a program, precomputes static paths, and binds
// supported calls to registry.
// Run it once before publishing the AST; expressions must not change afterward.
// Use ValidateCalls on a separate AST when calls should use the current context's
// registry instead, through CallFunc for values and CallPlanner for paths.
func Prepare(exprs []core.Expr, registry *stdlib.Registry) error {
	return (&validator{registry: registry, prepare: true}).validateAll(exprs)
}

type validator struct {
	registry *stdlib.Registry
	prepare  bool
}

func (v *validator) validateAll(exprs []core.Expr) error {
	for _, expr := range exprs {
		if err := v.validateExpr(expr); err != nil {
			return err
		}
	}
	return nil
}

func (v *validator) validateExpr(expr core.Expr) error {
	switch e := expr.(type) {
	case *core.CallExpr:
		fn, ok := v.registry.Get(e.Name)
		if !ok {
			return fmt.Errorf("%s: unknown function %q", e.Pos(), e.Name)
		}
		if err := fn.ValidateCall(e.Pos(), e.Args); err != nil {
			return err
		}
		for _, arg := range e.Args {
			if err := v.validateExpr(arg.Value); err != nil {
				return err
			}
		}
		// Fold after the walk: an argument holding a regex or timestamp literal
		// is only constant once validateExpr has prepared it.
		for i := range e.Args {
			e.Args[i].Value = tryFold(e.Args[i].Value)
		}
		if v.prepare {
			e.Plan = fn.PrepareCall(e.Args)
		}
	case *core.BinaryExpr:
		if err := v.validateExpr(e.Left); err != nil {
			return err
		}
		return v.validateExpr(e.Right)
	case *core.UnaryExpr:
		return v.validateExpr(e.Operand)
	case *core.AssignExpr:
		if err := v.validateExpr(e.Value); err != nil {
			return err
		}
		// Folding the right-hand side keeps `table = { ... }` at the top of a
		// program from rebuilding the object on every event.
		e.Value = tryFold(e.Value)
		return v.validateExpr(e.Target)
	case *core.IndexExpr:
		if err := v.validateExpr(e.Object); err != nil {
			return err
		}
		if err := v.validateExpr(e.Index); err != nil {
			return err
		}
		// Constant operator indices such as -1 can borrow the local's binding.
		switch e.Index.(type) {
		case *core.UnaryExpr, *core.BinaryExpr:
			e.Index = tryFold(e.Index)
		}
	case *core.ArrayExpr:
		for _, el := range e.Elements {
			if err := v.validateExpr(el); err != nil {
				return err
			}
		}
	case *core.ObjectExpr:
		seen := make(map[string]bool, len(e.Pairs))
		for _, kv := range e.Pairs {
			if seen[kv.Key] {
				return fmt.Errorf("%s: duplicate object key %q", e.Pos(), kv.Key)
			}
			seen[kv.Key] = true
			if err := v.validateExpr(kv.Value); err != nil {
				return err
			}
		}
	case *core.IfExpr:
		if err := v.validateExpr(e.Condition); err != nil {
			return err
		}
		if err := v.validateAll(e.Then); err != nil {
			return err
		}
		return v.validateAll(e.Else)
	case *core.PathExpr:
		for _, seg := range e.Segments {
			if seg.IsIndex() {
				if err := v.validateExpr(seg.Index); err != nil {
					return err
				}
			}
		}
		if v.prepare {
			e.StaticSegments = staticPathSegments(e.Segments)
		}
	case *core.DelExpr:
		return v.validateExpr(e.Target)
	case *core.ForExpr:
		if err := v.validateExpr(e.Iter); err != nil {
			return err
		}
		return v.validateAll(e.Body)
	case *core.RegexLit:
		re, err := regexp.Compile(e.Pattern)
		if err != nil {
			return fmt.Errorf("%s: invalid regex pattern %q: %w", e.Pos(), e.Pattern, err)
		}
		e.Compiled = re
	case *core.TimestampLit:
		layouts := []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02T15:04:05",
			"2006-01-02",
		}
		for _, layout := range layouts {
			if t, err := time.Parse(layout, e.Value); err == nil {
				e.Parsed = t
				return nil
			}
		}
		return fmt.Errorf("%s: cannot parse %q as a timestamp", e.Pos(), e.Value)
	}

	return nil
}

// A dynamic index or an invalid key leaves the whole path to ResolvePath,
// which preserves the order of evaluation and reports errors at runtime.
func staticPathSegments(segments []core.PathSegment) []core.Segment {
	resolved := make([]core.Segment, len(segments))
	for i, segment := range segments {
		if segment.IsField() {
			resolved[i] = core.FieldSeg(segment.Field)
			continue
		}
		value, ok := foldConst(segment.Index)
		if !ok {
			return nil
		}
		switch index := value.(type) {
		case core.IntegerValue:
			resolved[i] = core.IndexSeg(int(index.V))
		case core.StringValue:
			if index.V == "" {
				return nil
			}
			resolved[i] = core.FieldSeg(index.V)
		default:
			return nil
		}
	}
	return resolved
}
