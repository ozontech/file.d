package pipeline

import (
	"fmt"
	"runtime/debug"
)

// CriticalErrorHandler is the interface that plugins use to report fatal errors.
// It is injected top-down: FileD injects itself into pipelines, and pipelines
// inject themselves into every plugin through PluginDefaultParams.
//
// Implementations must be safe for concurrent use because a critical error may
// be reported from any plugin goroutine.
type CriticalErrorHandler interface {
	OnCriticalError(err error)
}

type noopCriticalErrorHandler struct{}

func (noopCriticalErrorHandler) OnCriticalError(error) {}

// NoopCriticalErrorHandler is a CriticalErrorHandler that does nothing.
// It is useful as a default value in tests and for handlers that don't have
// an upper-level receiver yet.
var NoopCriticalErrorHandler CriticalErrorHandler = noopCriticalErrorHandler{}

func criticalErrorFromPanic(rec any) error {
	return fmt.Errorf("panic recovered: %v\n%s", rec, debug.Stack())
}
