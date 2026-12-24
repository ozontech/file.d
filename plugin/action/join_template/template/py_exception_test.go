package template

import (
	"testing"

	"github.com/ozontech/file.d/plugin/action/join_template/sample"
	"github.com/stretchr/testify/require"
)

func BenchmarkPyExceptionStartMixedRes(b *testing.B) {
	lines := getLines(sample.PyException)

	for b.Loop() {
		for _, line := range lines {
			pyExceptionStartCheck(line)
		}
	}
}

func BenchmarkPyExceptionContinueMixedRes(b *testing.B) {
	lines := getLines(sample.PyException)

	for b.Loop() {
		for _, line := range lines {
			pyExceptionContinueCheck(line)
		}
	}
}

func BenchmarkPyExceptionStartNegativeRes(b *testing.B) {
	lines := getRandLines()

	for b.Loop() {
		for _, line := range lines {
			pyExceptionStartCheck(line)
		}
	}
}

func BenchmarkPyExceptionContinueNegativeRes(b *testing.B) {
	lines := getRandLines()

	for b.Loop() {
		for _, line := range lines {
			pyExceptionContinueCheck(line)
		}
	}
}

func TestPyExceptionStart(t *testing.T) {
	positive := []string{
		"Traceback (most recent call last):",
		"Traceback (most recent call last):   ",
		"+ Exception Group Traceback (most recent call last):",
		"  + Exception Group Traceback (most recent call last):",
		"\t+ Exception Group Traceback (most recent call last):",
	}

	negative := []string{
		"",
		"Traceback",
		"Traceback (most recent call last)",   // no colon
		" traceback (most recent call last):", // lowercase with leading space
		"During handling of the above exception, another exception occurred:",
		"ZeroDivisionError: division by zero",
		"  | Traceback (most recent call last):",   // nested group traceback
		"  +-+---------------- 1 ----------------", // group separator
	}

	for i, test := range getCases(positive, negative) {
		require.Equal(t, test.res, pyExceptionStartCheck(test.s), i)
	}
}

func TestContainsLeadingWhitespace(t *testing.T) {
	positive := []string{
		"  File \"/path/to/file.py\", line 1, in f",
		"\tFile \"/path/to/file.py\", line 1, in f",
		"    raise ValueError(\"boom\")",
		"    ~~~~^^^",
		"    ...<3 lines>...",
		"\n", // whitespace only
	}

	negative := []string{
		"",
		"Traceback (most recent call last):",
		"ZeroDivisionError: division by zero",
		"06:30:51 [ERROR] django.request: Internal Server Error: /path/",
	}

	for i, test := range getCases(positive, negative) {
		require.Equal(t, test.res, containsLeadingWhitespace(test.s), i)
	}
}

func TestContainsPyExceptionTrailingHeader(t *testing.T) {
	positive := []string{
		"ZeroDivisionError: division by zero",
		"ValueError: An example error",
		"botocore.errorfactory.NoSuchKey: An error occurred (NoSuchKey) when calling the GetObject operation: no such key",
		"KeyError: 'x'",
		"_CustomError: boom",
		"A.B.C: boom",
		"  ValueError: An example error", // leading spaces are allowed
	}

	negative := []string{
		"",
		"06:30:51 [ERROR] django.request: Internal Server Error: /path/", // starts with a digit
		"Traceback (most recent call last):",                             // no colon right after identifier
		"  File \"/path/to/file.py\", line 1, in f",                      // 'File' is followed by a space
		"raise ValueError",
		"Exception",   // no colon
		"Exception:",  // no space after colon
		": message",   // no identifier before colon
		"1Error: msg", // starts with a digit
	}

	for i, test := range getCases(positive, negative) {
		require.Equal(t, test.res, containsPyExceptionTrailingHeader(test.s), i)
	}
}

func TestContainsExceptionGroupTracebackHeader(t *testing.T) {
	positive := []string{
		"  + Exception Group Traceback (most recent call last):",
		"+ Exception Group Traceback (most recent call last):",
		"\t + Exception Group Traceback (most recent call last):",
	}

	negative := []string{
		"",
		"Traceback (most recent call last):",
		"  | Traceback (most recent call last):", // nested group traceback
		"  +-+---------------- 1 ----------------",            // group separator
		"+ Exception Group Traceback (most recent call last)", // no colon
	}

	for i, test := range getCases(positive, negative) {
		require.Equal(t, test.res, containsExceptionGroupTracebackHeader(test.s), i)
	}
}

func TestContainsSQLAlchemyHint(t *testing.T) {
	positive := []string{
		"[SQL: SELECT users.id AS users_id FROM users]",
		"(Background on this error at: https://sqlalche.me/e/20/e3q8)",
		"  [SQL: SELECT 1]",
	}

	negative := []string{
		"",
		"Traceback (most recent call last):",
		"sqlalchemy.exc.OperationalError: (psycopg2.OperationalError) connection refused",
		"[parameters: {'id': 1}]",
	}

	for i, test := range getCases(positive, negative) {
		require.Equal(t, test.res, containsSQLAlchemyHint(test.s), i)
	}
}
