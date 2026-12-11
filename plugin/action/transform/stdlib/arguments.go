package stdlib

import (
	"fmt"
	"slices"
	"strings"

	"github.com/ozontech/file.d/plugin/action/transform/core"
)

// Parameter describes a single parameter of a built-in function.
//
// Whether a parameter is positional or named is derived from Default,
// mirroring the Python/PHP model:
//
//   - Positional (Default == nil): supplied by position - fn(value) - always
//     required.
//   - Named (Default != nil): supplied by name - fn(name: value) - always
//     optional, falling back to Default when omitted.
//
// All positional parameters must be declared before any named parameter.
type Parameter struct {
	// Name is the parameter name. For named parameters it is the keyword used
	// at the call site: fn(name: value). For positional parameters it is used
	// as the key in the resolved argument map.
	Name string

	// Description documents the parameter for help output and generated docs.
	Description string

	// Default is the value substituted when a named parameter is omitted.
	// Its presence is what makes a parameter named (keyword-only) and optional;
	// a nil Default makes the parameter positional and required.
	Default core.Value

	// AcceptedKinds lists the value kinds this parameter accepts.
	// An empty slice means any kind is accepted.
	AcceptedKinds []core.ValueKind

	// Mode selects value evaluation or path resolution. The zero value keeps
	// ordinary function behavior. Path parameters are required and positional.
	Mode ArgumentMode

	// EventFieldOnly restricts a path parameter to a non-root event path.
	// The resolved leaf and dynamic indices are checked by the target at runtime.
	EventFieldOnly bool
}

type ArgumentMode uint8

const (
	ValueArgument ArgumentMode = iota
	PathArgument
)

// Named reports whether the parameter is keyword-only (bound by name).
func (p *Parameter) Named() bool { return p.Default != nil }

// Required reports whether the parameter must be supplied by the caller.
// Positional parameters are always required; named parameters never are.
func (p *Parameter) Required() bool { return p.Default == nil }

// ValidateCall checks argument structure and path parameters before execution.
// Value kinds remain runtime checks because arguments can be expressions.
func (c *CompiledFunc) ValidateCall(pos core.Position, args []core.Argument) error {
	positionalParams := c.params[:c.numPositional]
	namedParams := c.params[c.numPositional:]
	var positionalCount int
	seen := make(map[string]bool)
	for _, arg := range args {
		if arg.Name == "" {
			positionalCount++
			continue
		}
		if seen[arg.Name] {
			return fmt.Errorf("%s: function %q: duplicate argument %q", pos, c.Name(), arg.Name)
		}
		seen[arg.Name] = true
		if containsName(namedParams, arg.Name) {
			continue
		}
		if containsName(positionalParams, arg.Name) {
			return fmt.Errorf("%s: function %q: argument %q is positional and cannot be passed by name", pos, c.Name(), arg.Name)
		}
		return fmt.Errorf("%s: function %q: unknown argument %q", pos, c.Name(), arg.Name)
	}
	if positionalCount > c.numPositional {
		return fmt.Errorf("%s: function %q: too many arguments: expected at most %d, got %d", pos, c.Name(), c.numPositional, positionalCount)
	}
	if positionalCount < c.numPositional {
		return fmt.Errorf("%s: function %q: missing required argument %q", pos, c.Name(), positionalParams[positionalCount].Name)
	}
	positional := 0
	for _, arg := range args {
		if arg.Name != "" {
			continue
		}
		param := positionalParams[positional]
		positional++
		if param.Mode != PathArgument {
			continue
		}
		path, ok := arg.Value.(*core.PathExpr)
		if !ok {
			return fmt.Errorf("%s: function %q: argument %q must be a path", pos, c.Name(), param.Name)
		}
		if param.EventFieldOnly && (path.Root != core.EventRoot || len(path.Segments) == 0) {
			return fmt.Errorf("%s: function %q: argument %q requires event fields, not root or metadata paths", pos, c.Name(), param.Name)
		}
	}
	return nil
}

// Resolve binds evaluated call arguments to the function's parameters and
// returns them keyed by parameter name.
//
// Binding is strict (Python keyword-only style): positional arguments fill
// positional parameters by position, named arguments fill named parameters by
// name. A positional parameter cannot be supplied by name, and a named
// parameter cannot be supplied positionally.
func (c *CompiledFunc) Resolve(
	positional []core.Value,
	named map[string]core.Value,
) (map[string]core.Value, error) {
	if c.RequiresPreparation() {
		return nil, fmt.Errorf("function %q requires call preparation", c.Name())
	}
	positionalParams := c.params[:c.numPositional]
	namedParams := c.params[c.numPositional:]

	resolved := make(map[string]core.Value, len(c.params))

	// Seed named-parameter defaults (a named parameter always has a non-nil default).
	for _, p := range namedParams {
		resolved[p.Name] = p.Default
	}

	// Bind named arguments by name.
	for argName, val := range named {
		if _, ok := c.namedSet[argName]; ok {
			resolved[argName] = val
			continue
		}
		if containsName(positionalParams, argName) {
			return nil, fmt.Errorf(
				"function %q: argument %q is positional and cannot be passed by name",
				c.fn.Name(), argName)
		}
		return nil, fmt.Errorf("function %q: unknown argument %q", c.fn.Name(), argName)
	}

	// Bind positional arguments by position.
	if len(positional) > len(positionalParams) {
		return nil, fmt.Errorf(
			"function %q: too many arguments: expected at most %d, got %d",
			c.fn.Name(), len(positionalParams), len(positional))
	}
	for i, val := range positional {
		resolved[positionalParams[i].Name] = val
	}
	// Every positional parameter is required.
	if len(positional) < len(positionalParams) {
		return nil, fmt.Errorf(
			"function %q: missing required argument %q",
			c.fn.Name(), positionalParams[len(positional)].Name)
	}

	// Validate accepted kinds. Every parameter is present in resolved by now
	// (positionals are required, named ones are seeded), so no presence check.
	if c.checkKinds {
		for _, p := range c.params {
			if err := c.checkKind(&p, resolved[p.Name]); err != nil {
				return nil, err
			}
		}
	}

	return resolved, nil
}

func (c *CompiledFunc) checkKind(p *Parameter, value core.Value) error {
	if len(p.AcceptedKinds) > 0 && !slices.Contains(p.AcceptedKinds, value.Kind()) {
		return fmt.Errorf("function %q: argument %q: expected %s, got %s",
			c.fn.Name(), p.Name, joinKinds(p.AcceptedKinds), value.Kind())
	}
	return nil
}

func containsName(params []Parameter, name string) bool {
	for _, p := range params {
		if p.Name == name {
			return true
		}
	}
	return false
}

func joinKinds(kinds []core.ValueKind) string {
	parts := make([]string, len(kinds))
	for i, k := range kinds {
		parts[i] = k.String()
	}
	return strings.Join(parts, " or ")
}
