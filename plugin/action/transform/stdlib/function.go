package stdlib

import (
	"fmt"

	"github.com/ozontech/file.d/plugin/action/transform/core"
)

// Callable describes a registered function. Implementations provide exactly
// one execution interface: Function or PreparedFunction.
type Callable interface {
	Name() string
	Params() []Parameter
}

// Function is the interface for functions that consume only values.
//
// General call path:
//  1. Interpreter evaluates all argument expressions -> positional []Value + named map[string]Value
//  2. CompiledFunc.Resolve validates and maps them to the parameter list -> map[string]Value
//  3. Function.Call receives the resolved map and returns a Value
//
// Prepared calls use the optional indexedFunction entry point.
type Function interface {
	Callable

	// Call executes the function with fully-resolved, validated arguments.
	// args is keyed by parameter name and always contains every parameter
	// (required args + provided optional args + defaults).
	Call(args map[string]core.Value) (core.Value, error)
}

// PreparedFunction builds its own executor from validated argument expressions.
// Use it for operations such as rename that need the paths themselves.
// The executor must not capture an event or mutable invocation state.
type PreparedFunction interface {
	Callable
	PrepareCall(args []core.Argument) core.CallExecutor
}

// indexedFunction receives validated values in Params order, without maps.
// Implementations must not retain args or mutate shared constants/defaults.
type indexedFunction interface {
	CallIndexed(args []core.Value) (core.Value, error)
}

// statefulIndexedFunction optionally uses execution-owned scratch storage.
// State can be nil; implementations must then work without reuse. Neither state
// nor args may escape the call, and returned values must survive later reuse.
// Call and CallIndexed remain the supported entry points without runtime state.
type statefulIndexedFunction interface {
	indexedFunction
	CallIndexedWithState(state *core.CallState, args []core.Value) (core.Value, error)
}

// CompiledFunc is a Callable paired with its parameter signature precomputed
// once at registration. Argument resolution reads the cached signature instead
// of recomputing it, so nothing about the (static) parameter list is derived
// per call.
type CompiledFunc struct {
	fn            Callable
	valueFunc     Function
	preparedFunc  PreparedFunction
	params        []Parameter
	numPositional int
	namedSet      map[string]struct{}
	checkKinds    bool
}

func (c *CompiledFunc) Name() string { return c.fn.Name() }

func (c *CompiledFunc) Params() []Parameter { return c.params }

// Call invokes a value function with resolved arguments. For a PreparedFunction,
// use PrepareCall with the original expressions to obtain its executor.
func (c *CompiledFunc) Call(args map[string]core.Value) (core.Value, error) {
	if c.valueFunc == nil {
		return core.NullValue{}, fmt.Errorf("function %q requires call preparation", c.Name())
	}
	return c.valueFunc.Call(args)
}

// RequiresPreparation reports whether evaluated values alone are insufficient.
func (c *CompiledFunc) RequiresPreparation() bool { return c.preparedFunc != nil }

// PrepareCall binds an already structurally validated call to this function.
// A PreparedFunction builds its own executor. A Function with indexed support
// uses the shared CallPlan. Other functions use the general call path.
func (c *CompiledFunc) PrepareCall(args []core.Argument) core.CallExecutor {
	if c.preparedFunc != nil {
		return c.preparedFunc.PrepareCall(args)
	}
	fn, ok := c.fn.(indexedFunction)
	if !ok {
		return nil
	}

	defaults := make([]core.Value, len(c.params))
	for i, p := range c.params {
		defaults[i] = p.Default
	}
	slots := make([]int, len(args))
	positional := 0
	for i, arg := range args {
		if arg.Name == "" {
			slots[i] = positional
			positional++
			continue
		}
		for j := c.numPositional; j < len(c.params); j++ {
			if c.params[j].Name == arg.Name {
				slots[i] = j
				break
			}
		}
	}

	call := func(_ *core.CallState, values []core.Value) (core.Value, error) {
		return fn.CallIndexed(values)
	}
	if stateful, ok := fn.(statefulIndexedFunction); ok {
		call = stateful.CallIndexedWithState
	}

	return core.NewStatefulCallPlan(slots, defaults, func(state *core.CallState, pos core.Position, values []core.Value) (core.Value, error) {
		if c.checkKinds {
			for i := range c.params {
				if err := c.checkKind(&c.params[i], values[i]); err != nil {
					return core.NullValue{}, fmt.Errorf("%s: %w", pos, err)
				}
			}
		}
		result, err := call(state, values)
		if err != nil {
			return core.NullValue{}, fmt.Errorf("%s: %s: %w", pos, c.Name(), err)
		}
		return result, nil
	})
}

// compile precomputes the parameter signature and validates its shape.
func compile(fn Callable) (*CompiledFunc, error) {
	params := fn.Params()
	valueFunc, isValue := fn.(Function)
	preparedFunc, isPrepared := fn.(PreparedFunction)
	if isValue == isPrepared {
		return nil, fmt.Errorf("function %q must implement exactly one of Function or PreparedFunction", fn.Name())
	}

	numPositional := 0
	seenNamed := false
	checkKinds := false
	namedSet := make(map[string]struct{})

	for _, p := range params {
		if p.Mode != ValueArgument && p.Mode != PathArgument {
			return nil, fmt.Errorf("function %q: parameter %q has an invalid argument mode", fn.Name(), p.Name)
		}
		if p.Mode == PathArgument && (!isPrepared || p.Named() || len(p.AcceptedKinds) > 0) {
			return nil, fmt.Errorf("function %q: path parameter %q requires PreparedFunction, no default and no value kinds", fn.Name(), p.Name)
		}
		if p.EventFieldOnly && p.Mode != PathArgument {
			return nil, fmt.Errorf("function %q: EventFieldOnly requires a path parameter", fn.Name())
		}
		if len(p.AcceptedKinds) > 0 {
			checkKinds = true
		}
		if p.Named() {
			seenNamed = true
			namedSet[p.Name] = struct{}{}
			continue
		}
		// Positional parameter.
		if seenNamed {
			return nil, fmt.Errorf(
				"function %q: positional parameter %q must be declared before named parameters",
				fn.Name(), p.Name)
		}
		numPositional++
	}

	return &CompiledFunc{
		fn:            fn,
		valueFunc:     valueFunc,
		preparedFunc:  preparedFunc,
		params:        params,
		numPositional: numPositional,
		namedSet:      namedSet,
		checkKinds:    checkKinds,
	}, nil
}
