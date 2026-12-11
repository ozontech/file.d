package stdlib

import "fmt"

var registry *Registry

func init() {
	registry = newRegistry()

	registry.mustRegister(upcase{})
	registry.mustRegister(parseRegex{})
	registry.mustRegister(toString{})
	registry.mustRegister(after{})
	registry.mustRegister(before{})
	registry.mustRegister(between{})
	registry.mustRegister(parseRegexAll{})
	registry.mustRegister(join{})
	registry.mustRegister(trim{})
	registry.mustRegister(trimLeft{})
	registry.mustRegister(trimRight{})
	registry.mustRegister(trimTo{})
	registry.mustRegister(trimToLeft{})
	registry.mustRegister(trimToRight{})
	registry.mustRegister(slice{})
	registry.mustRegister(lookup{})
	registry.mustRegister(exists{})
	registry.mustRegister(rename{})
}

func GetRegistry() *Registry {
	return registry
}

// Registry holds all built-in functions available during program execution.
// It is built once at startup and shared across all Program.Run calls.
type Registry struct {
	functions map[string]*CompiledFunc
}

func newRegistry() *Registry {
	return &Registry{
		functions: make(map[string]*CompiledFunc),
	}
}

func (r *Registry) register(fn Callable) error {
	name := fn.Name()
	if _, exists := r.functions[name]; exists {
		return fmt.Errorf("function %q is already registered", name)
	}
	compiled, err := compile(fn)
	if err != nil {
		return err
	}
	r.functions[name] = compiled
	return nil
}

func (r *Registry) mustRegister(fn Callable) {
	if err := r.register(fn); err != nil {
		panic(fmt.Sprintf("transform: %s", err))
	}
}

func (r *Registry) Get(name string) (*CompiledFunc, bool) {
	fn, ok := r.functions[name]
	return fn, ok
}
