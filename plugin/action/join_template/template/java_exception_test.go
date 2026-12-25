package template

import (
	"testing"

	"github.com/ozontech/file.d/plugin/action/join_template/sample"
	"github.com/stretchr/testify/require"
)

func BenchmarkJavaStartMixedRes(b *testing.B) {
	lines := getLines(sample.JavaException)
	for b.Loop() {
		for _, line := range lines {
			javaStartCheck(line)
		}
	}
}

func BenchmarkJavaContinueMixedRes(b *testing.B) {
	lines := getLines(sample.JavaException)
	for b.Loop() {
		for _, line := range lines {
			javaContinueCheck(line)
		}
	}
}

func BenchmarkJavaStartNegativeRes(b *testing.B) {
	lines := getRandLines()
	for b.Loop() {
		for _, line := range lines {
			javaStartCheck(line)
		}
	}
}

func BenchmarkJavaContinueNegativeRes(b *testing.B) {
	lines := getRandLines()
	for b.Loop() {
		for _, line := range lines {
			javaContinueCheck(line)
		}
	}
}

func TestJavaStartCheck(t *testing.T) {
	positive := []string{
		`Exception in thread "main" java.io.IOException: Read failed`,
		"java.lang.AssertionError\n",
		"java.lang.Throwable: trace",
		"com.example.Worker$TaskException: timeout",
		`Exception in thread "main" java.lang.ThreadDeath`,
		`Exception in thread "main" com.foo.MyFault`,
		`Exception in thread "main" java.lang.Exception`,
	}

	negative := []string{
		"Error: request failed",
		"INFO caught java.io.IOException",
		"java.lang.ExceptionHandler: started",
		"Caused by: java.io.IOException",
		`Exception in thread "main"`,
	}

	for _, tt := range getCases(positive, negative) {
		require.Equal(t, tt.res, javaStartCheck(tt.s), "%q", tt.s)
	}
}

func TestJavaContinueCheck(t *testing.T) {
	positive := []string{
		"\tat com.example.App.main(App.java:10)\n",
		"    at java.base/java.lang.Thread.run(Thread.java:1583)",
		"Caused by: java.io.IOException: Read failed",
		"\tSuppressed: java.io.IOException: Close failed",
		"\tCaused by: java.lang.IllegalStateException: Stream closed",
		"\t\t... 1 more\r\n",
		"    ... 2 common frames omitted",
		"\tat java.base@17.0.1/java.lang.Thread.run(Thread.java:833)",
	}

	negative := []string{
		"java.lang.RuntimeException: next exception",
		"server started",
		"at com.example.App.main(App.java:10)",
		"Suppressed: java.io.IOException",
		"\t... x more",
	}

	for _, tt := range getCases(positive, negative) {
		require.Equal(t, tt.res, javaContinueCheck(tt.s), "%q", tt.s)
	}
}
