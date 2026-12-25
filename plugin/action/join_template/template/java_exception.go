package template

import (
	"strings"

	"github.com/ozontech/file.d/plugin/action/join_template/ascii"
)

const javaTrailingSpace = " \t\n\f\r"

func javaStartCheck(s string) bool {
	line, inThread := strings.CutPrefix(s, `Exception in thread "`)
	if inThread {
		thread, afterThread, ok := strings.Cut(line, `" `)
		if !ok || strings.Contains(thread, `"`) {
			return false
		}
		line = afterThread
	}

	name, _, _ := strings.Cut(strings.TrimRight(line, javaTrailingSpace), ":")
	if inThread {
		return hasValidJavaNameChars(name)
	}

	hasSuffix := strings.HasSuffix(name, "Exception") ||
		strings.HasSuffix(name, "Throwable") ||
		strings.HasSuffix(name, "Error")

	return hasSuffix && strings.Contains(name, ".") && hasValidJavaNameChars(name)
}

func javaContinueCheck(s string) bool {
	line := strings.TrimLeft(s, " \t")
	hasIndent := len(line) < len(s)

	if strings.HasPrefix(line, "Caused by: ") || (hasIndent && strings.HasPrefix(line, "Suppressed: ")) {
		return true
	}
	if !hasIndent {
		return false
	}

	line = strings.TrimRight(line, javaTrailingSpace)
	if call, ok := strings.CutPrefix(line, "at "); ok {
		method, location, _ := strings.Cut(call, "(")
		if method == "" || !strings.HasSuffix(location, ")") {
			return false
		}

		for _, c := range []byte(method) {
			if !ascii.IsLetterOrUnderscoreOrDigit(c) && strings.IndexByte("$.<>/@", c) < 0 {
				return false
			}
		}

		return true
	}

	// Matches "... N more" and  "... N common frames omitted"
	tail, ok := strings.CutPrefix(line, "... ")
	if !ok {
		return false
	}
	count, suffix, _ := strings.Cut(tail, " ")

	return containsOnlyDigits(count) && (suffix == "more" || suffix == "common frames omitted")
}

func hasValidJavaNameChars(name string) bool {
	for _, c := range []byte(name) {
		if c != '.' && c != '$' && !ascii.IsLetterOrUnderscoreOrDigit(c) {
			return false
		}
	}
	return name != ""
}
