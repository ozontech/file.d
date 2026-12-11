package runtime

import (
	"fmt"

	"github.com/ozontech/file.d/plugin/action/transform/core"
	"github.com/ozontech/file.d/plugin/action/transform/stdlib"
)

const (
	maxRetainedScopeEntries = 64
	// A loop can evaluate many literals. Bound both their count and their size.
	maxRetainedLiteralsPerKind = 16
	maxRetainedLiteralSize     = 64
)

// Context carries all runtime state available during expression evaluation.
//
// Each execution has its own context. Dynamic array and object literals
// belong to that execution and may be used until Reset.
type Context struct {
	target        core.Target
	registry      *stdlib.Registry
	scope         map[string]localVariable
	scopePeakSize int
	calls         core.CallState

	// Each evaluation, including each loop iteration, gets its own slot.
	arrays      [][]core.Value
	objects     []map[string]core.Value
	usedArrays  int
	usedObjects int
}

type localVariable struct {
	value core.Value
	owned bool
}

func NewContext(target core.Target, registry *stdlib.Registry) *Context {
	return &Context{
		target:   target,
		registry: registry,
	}
}

// Reset ends the current execution and makes its buffers available to the next.
// Only context-owned containers are cleared. No call may be active during Reset.
func (c *Context) Reset() {
	clear(c.scope)
	if c.scopePeakSize > maxRetainedScopeEntries {
		c.scope = nil
	}
	c.scopePeakSize = 0
	c.calls.Reset()
	for _, values := range c.arrays[:c.usedArrays] {
		clear(values)
	}
	for _, fields := range c.objects[:c.usedObjects] {
		clear(fields)
	}
	c.usedArrays = 0
	c.usedObjects = 0
}

// CallState provides invocation storage owned by this execution, not the shared
// program or registry. The Context must not be reset during an active call.
func (c *Context) CallState() *core.CallState {
	return &c.calls
}

// NewArrayLiteral provides a slice of the requested length for one evaluation.
func (c *Context) NewArrayLiteral(size int) []core.Value {
	if size == 0 || size > maxRetainedLiteralSize || c.usedArrays == maxRetainedLiteralsPerKind {
		return make([]core.Value, size)
	}
	i := c.usedArrays
	c.usedArrays++
	if i == len(c.arrays) {
		c.arrays = append(c.arrays, nil)
	}
	if cap(c.arrays[i]) < size {
		c.arrays[i] = make([]core.Value, size)
	}
	c.arrays[i] = c.arrays[i][:size]
	// Keep spare capacity private to the slot if the caller appends.
	return c.arrays[i][:size:size]
}

// NewObjectLiteral provides an empty map for one evaluation.
func (c *Context) NewObjectLiteral(size int) map[string]core.Value {
	if size > maxRetainedLiteralSize || c.usedObjects == maxRetainedLiteralsPerKind {
		return make(map[string]core.Value, size)
	}
	i := c.usedObjects
	c.usedObjects++
	if i == len(c.objects) {
		c.objects = append(c.objects, make(map[string]core.Value, size))
	}
	return c.objects[i]
}

func (c *Context) GetVar(name string) (core.Value, bool) {
	local, ok := c.scope[name]
	if local.owned {
		// The caller may retain the value in another variable, call or loop.
		local.owned = false
		c.scope[name] = local
	}
	return local.value, ok
}

func (c *Context) VarForIndex(name string) (core.Value, bool) {
	local := c.scope[name]
	return local.value, local.owned
}

func (c *Context) SetVar(name string, value core.Value) {
	c.setLocal(name, localVariable{value: value})
}

func (c *Context) SetOwnedVar(name string, value core.Value) {
	c.setLocal(name, localVariable{value: value, owned: true})
}

func (c *Context) setLocal(name string, local localVariable) {
	if c.scope == nil {
		c.scope = make(map[string]localVariable)
	}
	c.scope[name] = local
	c.scopePeakSize = max(c.scopePeakSize, len(c.scope))
}

func (c *Context) DeleteVar(name string) {
	delete(c.scope, name)
}

func (c *Context) GetTarget() core.Target {
	return c.target
}

// PlanCall preserves path arguments when a call has no attached executor.
// It resolves the function against this context's registry. Value functions
// use CallFunc, including custom implementations.
func (c *Context) PlanCall(expr *core.CallExpr) (core.CallExecutor, error) {
	fn, ok := c.registry.Get(expr.Name)
	if !ok || !fn.RequiresPreparation() {
		return nil, nil
	}
	if err := fn.ValidateCall(expr.Pos(), expr.Args); err != nil {
		return nil, err
	}
	return fn.PrepareCall(expr.Args), nil
}

func (c *Context) CallFunc(pos core.Position, name string, positional []core.Value, named map[string]core.Value) (core.Value, error) {
	fn, ok := c.registry.Get(name)
	if !ok {
		return core.NullValue{}, fmt.Errorf("%s: unknown function %q", pos, name)
	}
	resolved, err := fn.Resolve(positional, named)
	if err != nil {
		return core.NullValue{}, fmt.Errorf("%s: %w", pos, err)
	}
	result, err := fn.Call(resolved)
	if err != nil {
		return core.NullValue{}, fmt.Errorf("%s: %s: %w", pos, name, err)
	}
	return result, nil
}
