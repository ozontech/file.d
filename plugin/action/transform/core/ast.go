package core

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

type EvalContext interface {
	GetVar(string) (Value, bool)
	SetVar(string, Value)
	// VarForIndex borrows the binding without exposing its container. The bool
	// reports whether the binding owns a private copy. GetVar publishes it.
	VarForIndex(name string) (Value, bool)
	// SetOwnedVar installs a new collection whose only reference is this binding.
	SetOwnedVar(name string, value Value)
	DeleteVar(string)
	GetTarget() Target
	CallFunc(pos Position, name string, positional []Value, named map[string]Value) (Value, error)
	// CallState returns the non-nil state owned by this execution.
	CallState() *CallState
	// Each literal evaluation gets a distinct container until the context is reset.
	// Arrays have the requested length. Objects start empty.
	NewArrayLiteral(size int) []Value
	NewObjectLiteral(size int) map[string]Value
}

type Position interface {
	String() string
}

type Expr interface {
	Pos() Position
	Eval(ctx EvalContext) (Value, error)
}

type Node struct {
	pos Position
}

func NewNode(pos Position) Node {
	return Node{pos: pos}
}

func (n Node) Pos() Position {
	return n.pos
}

type IntLit struct {
	Node
	Value int64
}

type FloatLit struct {
	Node
	Value float64
}

type StringLit struct {
	Node
	Value string
}

type BoolLit struct {
	Node
	Value bool
}

type NullLit struct {
	Node
}

type RegexLit struct {
	Node
	Pattern  string
	Compiled *regexp.Regexp
}

type TimestampLit struct {
	Node
	Value  string
	Parsed time.Time
}

type ConstExpr struct {
	Node
	V Value
}

type IdentExpr struct {
	Node
	Name string
}

type PathSegment struct {
	Field string
	Index Expr
}

func (s PathSegment) IsField() bool { return s.Field != "" }
func (s PathSegment) IsIndex() bool { return s.Index != nil }

type PathExpr struct {
	Node
	Root     PathRoot
	Segments []PathSegment

	// StaticSegments holds the read-only runtime segments of a prepared path.
	// A nil slice means the segments must be resolved at evaluation time.
	StaticSegments []Segment
}

type ArrayExpr struct {
	Node
	Elements []Expr
}

type KVPair struct {
	Key   string
	Value Expr
}

type ObjectExpr struct {
	Node
	Pairs []KVPair
}

type UnaryExpr struct {
	Node
	Op      string
	Operand Expr
}

type BinaryExpr struct {
	Node
	Left  Expr
	Op    string
	Right Expr
}

type AssignExpr struct {
	Node
	Target Expr
	Value  Expr
}

type IndexExpr struct {
	Node
	Object Expr
	Index  Expr
}

type Argument struct {
	Name  string
	Value Expr
}

type CallExpr struct {
	Node
	Name string
	Args []Argument

	// Plan binds this call to its preparation-time registry. A nil plan uses
	// the context's CallPlanner or EvalContext.CallFunc, allowing unprepared
	// calls and custom registries.
	Plan CallExecutor
}

type IfExpr struct {
	Node
	Condition Expr
	Then      []Expr
	Else      []Expr
}

type AbortExpr struct {
	Node
}

type DelExpr struct {
	Node
	Target *PathExpr
}

type ForExpr struct {
	Node
	Index string
	Item  string
	Iter  Expr
	Body  []Expr
}

// dumpValue renders a value for debug output, sorting object keys so that the
// dump of a folded constant is stable across runs.
//
// Value.String() deliberately does not sort: it sits on the runtime path of
// to_string(value), and debug output is the only place that needs a stable order
func dumpValue(v Value) string {
	switch t := v.(type) {
	case StringValue:
		return fmt.Sprintf("%q", t.V)

	case ArrayValue:
		parts := make([]string, len(t.V))
		for i, el := range t.V {
			parts[i] = dumpValue(el)
		}
		return "[" + strings.Join(parts, ", ") + "]"

	case ObjectValue:
		keys := make([]string, 0, len(t.V))
		for k := range t.V {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		parts := make([]string, 0, len(t.V))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%q: %s", k, dumpValue(t.V[k])))
		}
		return "{" + strings.Join(parts, ", ") + "}"
	}

	return v.String()
}

// DumpAST returns a human-readable representation of the AST.
// Use only for debug
func DumpAST(expr Expr, depth int) string {
	pad := strings.Repeat("  ", depth)
	p := depth + 1

	switch e := expr.(type) {
	case *IntLit:
		return fmt.Sprintf("%sIntLit(%d)", pad, e.Value)
	case *FloatLit:
		return fmt.Sprintf("%sFloatLit(%g)", pad, e.Value)
	case *StringLit:
		return fmt.Sprintf("%sStringLit(%q)", pad, e.Value)
	case *BoolLit:
		return fmt.Sprintf("%sBoolLit(%v)", pad, e.Value)
	case *NullLit:
		return fmt.Sprintf("%sNullLit", pad)
	case *RegexLit:
		return fmt.Sprintf("%sRegexLit(%q)", pad, e.Pattern)
	case *TimestampLit:
		return fmt.Sprintf("%sTimestampLit(%q)", pad, e.Value)
	case *ConstExpr:
		return fmt.Sprintf("%sConst(%s)", pad, dumpValue(e.V))
	case *IdentExpr:
		return fmt.Sprintf("%sIdent(%s)", pad, e.Name)

	case *PathExpr:
		root := "."
		if e.Root == MetadataRoot {
			root = "%"
		}
		parts := make([]string, 0, len(e.Segments))
		for _, s := range e.Segments {
			if s.IsField() {
				parts = append(parts, s.Field)
			} else {
				parts = append(parts, fmt.Sprintf("[%s]", DumpAST(s.Index, 0)))
			}
		}
		return fmt.Sprintf("%sPath(%s%s)", pad, root, strings.Join(parts, "."))

	case *ArrayExpr:
		lines := []string{fmt.Sprintf("%sArray", pad)}
		for _, el := range e.Elements {
			lines = append(lines, DumpAST(el, p))
		}
		return strings.Join(lines, "\n")

	case *ObjectExpr:
		lines := []string{fmt.Sprintf("%sObject", pad)}
		for _, kv := range e.Pairs {
			lines = append(lines, fmt.Sprintf("%s  key(%q):", pad, kv.Key), DumpAST(kv.Value, p+1))
		}
		return strings.Join(lines, "\n")

	case *UnaryExpr:
		return fmt.Sprintf("%sUnary(%s)\n%s", pad, e.Op, DumpAST(e.Operand, p))

	case *BinaryExpr:
		return fmt.Sprintf("%sBinary(%s)\n%s\n%s",
			pad, e.Op,
			DumpAST(e.Left, p),
			DumpAST(e.Right, p),
		)

	case *AssignExpr:
		return fmt.Sprintf("%sAssign\n%s\n%s",
			pad,
			DumpAST(e.Target, p),
			DumpAST(e.Value, p),
		)

	case *IndexExpr:
		return fmt.Sprintf("%sIndex\n%s\n%s",
			pad,
			DumpAST(e.Object, p),
			DumpAST(e.Index, p),
		)

	case *CallExpr:
		lines := []string{fmt.Sprintf("%sCall(%s)", pad, e.Name)}
		for _, arg := range e.Args {
			if arg.Name != "" {
				lines = append(lines, fmt.Sprintf("%s  named(%s:)", pad, arg.Name), DumpAST(arg.Value, p+1))
			} else {
				lines = append(lines, DumpAST(arg.Value, p))
			}
		}
		return strings.Join(lines, "\n")

	case *IfExpr:
		lines := []string{
			fmt.Sprintf("%sIf", pad),
			fmt.Sprintf("%s  condition:", pad),
			DumpAST(e.Condition, p+1),
			fmt.Sprintf("%s  then:", pad),
		}
		for _, t := range e.Then {
			lines = append(lines, DumpAST(t, p+1))
		}
		if len(e.Else) > 0 {
			lines = append(lines, fmt.Sprintf("%s  else:", pad))
			for _, el := range e.Else {
				lines = append(lines, DumpAST(el, p+1))
			}
		}
		return strings.Join(lines, "\n")

	case *AbortExpr:
		return fmt.Sprintf("%sAbort", pad)
	case *DelExpr:
		return fmt.Sprintf("%sDel\n%s", pad, DumpAST(e.Target, p))

	case *ForExpr:
		lines := []string{
			fmt.Sprintf("%sFor(index=%q, item=%q)", pad, e.Index, e.Item),
			fmt.Sprintf("%s  iter:", pad),
			DumpAST(e.Iter, p+1),
		}
		if len(e.Body) > 0 {
			lines = append(lines, fmt.Sprintf("%s  body:", pad))
			for _, b := range e.Body {
				lines = append(lines, DumpAST(b, p+1))
			}
		}
		return strings.Join(lines, "\n")
	}

	return fmt.Sprintf("%s<unknown Node %T>", pad, expr)
}
