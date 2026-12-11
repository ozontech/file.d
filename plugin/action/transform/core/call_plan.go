package core

import "slices"

// CallExecutor is an immutable prepared call. It may bind expressions and
// constants, but must obtain the target and mutable state from each context.
type CallExecutor interface {
	EvalCall(ctx EvalContext, expr *CallExpr) (Value, error)
}

// CallPlanner resolves calls that require preparation against the current context.
// A nil executor preserves CallFunc. The shared expression must not be modified.
type CallPlanner interface {
	PlanCall(expr *CallExpr) (CallExecutor, error)
}

// StatefulCallFunc executes a call with arguments in parameter order. State is
// nil for contexts without a CallStateProvider. The function must not retain
// state or args, mutate shared defaults, or return values backed by reusable storage.
type StatefulCallFunc func(state *CallState, pos Position, args []Value) (Value, error)

// CallPlan is an immutable binding of source arguments to parameter slots.
// Only the layout and callable are shared; each evaluation owns its values.
type CallPlan struct {
	slots    []int
	defaults []Value
	call     StatefulCallFunc
}

// NewCallPlan binds an already validated call. slots maps each source argument
// to a parameter index; defaults has one entry per parameter. The callable must
// neither retain the argument slice nor mutate shared default values.
func NewCallPlan(slots []int, defaults []Value, call func(Position, []Value) (Value, error)) *CallPlan {
	return NewStatefulCallPlan(slots, defaults, func(_ *CallState, pos Position, values []Value) (Value, error) {
		return call(pos, values)
	})
}

// NewStatefulCallPlan binds a call that receives the current execution's state.
func NewStatefulCallPlan(slots []int, defaults []Value, call StatefulCallFunc) *CallPlan {
	return &CallPlan{
		slots:    slices.Clone(slots),
		defaults: slices.Clone(defaults),
		call:     call,
	}
}

func (p *CallPlan) EvalCall(ctx EvalContext, expr *CallExpr) (Value, error) {
	var state *CallState
	if provider, ok := ctx.(CallStateProvider); ok {
		state = provider.CallState()
	}
	var values []Value
	if state != nil {
		values = state.acquire(len(p.defaults))
		defer state.release(values)
	} else {
		values = make([]Value, len(p.defaults))
	}
	copy(values, p.defaults)
	for i, arg := range expr.Args {
		value, err := arg.Value.Eval(ctx)
		if err != nil {
			return NullValue{}, err
		}
		// Materialize before evaluating the next argument, which may mutate
		// the event referenced by a JSONNodeValue.
		values[p.slots[i]] = resolve(value)
	}
	return p.call(state, expr.Pos(), values)
}
