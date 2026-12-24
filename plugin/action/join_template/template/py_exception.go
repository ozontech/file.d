package template

import (
	"strings"

	"github.com/ozontech/file.d/plugin/action/join_template/ascii"
)

const (
	pyTracebackHeader = "Traceback (most recent call last):"

	// The first line of an uncaught Python 3.11 ExceptionGroup traceback,
	// e.g. "  + Exception Group Traceback (most recent call last):".
	pyExceptionGroupTracebackHeader = "+ Exception Group Traceback (most recent call last):"

	// SQLAlchemy appends these lines to the exception message, e.g.:
	// - [SQL: SELECT ...]
	// - (Background on this error at: https://sqlalche.me/e/20/...)
	sqlAlchemySQLHint        = "[SQL: "
	sqlAlchemyBackgroundHint = "(Background on this error at: "
)

// replaces regexp ^Traceback \(most recent call last\):
// and detects the Python 3.11 ExceptionGroup traceback header:
// ^\s*\+ Exception Group Traceback \(most recent call last\):
func pyExceptionStartCheck(s string) bool {
	if strings.HasPrefix(s, pyTracebackHeader) {
		return true
	}

	return containsExceptionGroupTracebackHeader(s)
}

// replaces regexps:
// - (^\s)
// - (^(?!\d)[A-Za-z_][\w.]*:\s)
// and keeps SQLAlchemy trailing lines ([SQL: ..., (Background on this error at: ...))
// inside the joined event.
func pyExceptionContinueCheck(s string) bool {
	return containsLeadingWhitespace(s) ||
		containsPyExceptionTrailingHeader(s) ||
		containsSQLAlchemyHint(s)
}

// containsExceptionGroupTracebackHeader detects the first line of a Python 3.11
// ExceptionGroup traceback, allowing optional leading whitespace, e.g.:
// - "  + Exception Group Traceback (most recent call last):"
func containsExceptionGroupTracebackHeader(s string) bool {
	i := firstNonSpaceIndex(s)
	if i == -1 {
		return false
	}

	return strings.HasPrefix(s[i:], pyExceptionGroupTracebackHeader)
}

// containsSQLAlchemyHint detects SQLAlchemy trailing lines which follow the
// exception header and start with '[' or '(', e.g.:
// - [SQL: SELECT ...]
// - (Background on this error at: https://sqlalche.me/e/20/...)
func containsSQLAlchemyHint(s string) bool {
	i := firstNonSpaceIndex(s)
	if i == -1 {
		return false
	}

	s = s[i:]

	return strings.HasPrefix(s, sqlAlchemySQLHint) ||
		strings.HasPrefix(s, sqlAlchemyBackgroundHint)
}

// replaces regexp ^\s
func containsLeadingWhitespace(s string) bool {
	return s != "" && ascii.IsSpace(s[0])
}

// replaces regexp (^(?!\d)[A-Za-z_][\w.]*:\s)
// it recognizes the trailing exception line, e.g.:
// - ZeroDivisionError: division by zero
// - botocore.errorfactory.NoSuchKey: An error occurred ...
func containsPyExceptionTrailingHeader(s string) bool {
	i := firstNonSpaceIndex(s)
	if i == -1 {
		return false
	}

	s = s[i:]

	if !ascii.IsLetterOrUnderscore(s[0]) {
		return false
	}

	i = 1
	for ; i < len(s); i++ {
		c := s[i]
		if !ascii.IsLetterOrUnderscoreOrDigit(c) && c != '.' {
			break
		}
	}

	if i >= len(s) || s[i] != ':' {
		return false
	}

	i++
	if i >= len(s) {
		return false
	}

	return ascii.IsSpace(s[i])
}
