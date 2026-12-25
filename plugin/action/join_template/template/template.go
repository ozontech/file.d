package template

import (
	"fmt"
)

const (
	nameGoPanic     = "go_panic"
	nameCSException = "cs_exception"
	nameGoDataRace  = "go_data_race"
	namePyException = "py_exception"
)

type Template struct {
	StartCheck    func(string) bool
	ContinueCheck func(string) bool
	Negate        bool

	// IsChainHeader detects a line that indicates the next Start line continues
	// the current join instead of starting a new one (Python exception chaining).
	// Optional.
	IsChainHeader func(string) bool
}

var templates = map[string]Template{
	// start regex: ^(panic:)|(http: panic serving)|^(fatal error:)
	// continue regex: (^\s*$)|(goroutine [0-9]+ \[)|(\.go:[0-9]+)|(created by .*\/?.*\.)|(^\[signal)|(panic.+[0-9]x[0-9,a-f]+)|(panic:)|([A-Za-z_]+[A-Za-z0-9_]*\)?\.[A-Za-z0-9_]+\(.*\))
	nameGoPanic: {
		StartCheck:    goPanicStartCheck,
		ContinueCheck: goPanicContinueCheck,
	},

	// start regex: ^\s*(?i)Unhandled exception
	// continue regex: (^\s*at\s.*)|(\s*--->)|(^(?i)\s*--- End of)|(\.?\w+\.?Exception:)
	nameCSException: {
		StartCheck:    sharpStartCheck,
		ContinueCheck: sharpContinueCheck,
	},
	nameGoDataRace: {
		StartCheck:    goDataRaceStartCheck,
		ContinueCheck: goDataRaceFinishCheck,
		Negate:        true,
	},

	// start: ^Traceback \(most recent call last\): or the Python 3.11 ExceptionGroup header
	//   ^\s*\+ Exception Group Traceback \(most recent call last\):
	// continue: (^\s)|(^\s*$)|(^(?!\d)[A-Za-z_][\w.]*:\s)|(^\[SQL: )|(^\(Background on this error at: )
	//   |(^During handling of the above exception, another exception occurred:$)
	//   |(^The above exception was the direct cause of the following exception:$)
	// a Traceback following a chaining header continues the same joined event.
	namePyException: {
		StartCheck:    pyExceptionStartCheck,
		ContinueCheck: pyExceptionContinueCheck,
		IsChainHeader: containsPyExceptionChainingHeader,
	},
}

func InitTemplate(name string) (Template, error) {
	res, ok := templates[name]
	if !ok {
		return Template{}, fmt.Errorf("join template %q not found", name)
	}

	if res.StartCheck == nil || res.ContinueCheck == nil {
		return Template{}, fmt.Errorf("no check funcs for template %q", name)
	}

	return res, nil
}
