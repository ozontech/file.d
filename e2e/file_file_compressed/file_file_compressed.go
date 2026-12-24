package file_file_compressed

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/test"
	"github.com/stretchr/testify/require"
)

const hostCount = 3

type Config struct {
	Count int

	inputDir      string
	gzipDir       string
	archiveDir    string
	resultPattern string
}

func (c *Config) Configure(t *testing.T, conf *cfg.Config, pipelineName string) {
	c.inputDir = t.TempDir()
	c.gzipDir = t.TempDir()
	c.archiveDir = t.TempDir()
	resultDir := t.TempDir()
	c.resultPattern = filepath.Join(resultDir, "*.log")

	writer := conf.Pipelines[pipelineName].Raw
	writerInput := writer.Get("input")
	writerInput.Set("watching_dir", c.inputDir)
	writerInput.Set("filename_pattern", "messages.log")
	writerInput.Set("offsets_file", filepath.Join(t.TempDir(), "offsets.yaml"))

	writerOutput := writer.Get("output")
	writerOutput.Set("target_file", filepath.Join(c.gzipDir, writerOutput.Get("target_file").MustString()))

	reader := conf.Pipelines[pipelineName+"_reader"].Raw
	readerInput := reader.Get("input")
	readerInput.Get("paths").Set("include", []string{filepath.Join(c.gzipDir, "**", "*.log.gz")})
	readerInput.Set("offsets_file", filepath.Join(t.TempDir(), "offsets.yaml"))
	readerInput.Set("move_to_dir", c.archiveDir)

	readerOutput := reader.Get("output")
	readerOutput.Set("target_file", filepath.Join(resultDir, "result.log"))
}

func (c *Config) Send(t *testing.T) {
	file, err := os.Create(filepath.Join(c.inputDir, "messages.log"))
	require.NoError(t, err)
	defer func() { _ = file.Close() }()

	const line = `{"timestamp":"2025-03-14 12:34:56","host":"web-%d","key":"value"}` + "\n"
	const chunks = 4
	written, perChunk := 0, c.Count/chunks

	for chunk := range chunks {
		for range perChunk {
			_, err = fmt.Fprintf(file, line, written%hostCount+1)
			require.NoError(t, err)
			written++
		}

		test.WaitProcessEvents(t, written, 100*time.Millisecond, 20*time.Second, c.resultPattern)
		require.Equal(t, written, test.CountLines(t, c.resultPattern))
		require.Empty(t, test.GetMatches(t, filepath.Join(c.archiveDir, "*")),
			"archiving started before the reader delivered chunk %d", chunk+1)
	}
}

func (c *Config) Validate(t *testing.T) {
	test.WaitProcessEvents(t, c.Count, 100*time.Millisecond, 20*time.Second, c.resultPattern)
	require.Equal(t, c.Count, test.CountLines(t, c.resultPattern))

	const timeDir = "2025/03/14"
	wantByDir := make(map[string][]byte, hostCount)
	for i := 1; i <= hostCount; i++ {
		subdir := filepath.Join(timeDir, fmt.Sprintf("web-%d", i))
		active := test.GetMatches(t, filepath.Join(c.gzipDir, subdir, "*_file-d.log.gz"))
		require.Len(t, active, 1)

		data, err := os.ReadFile(active[0])
		require.NoError(t, err)
		wantByDir[subdir] = data
	}

	require.Eventually(t, func() bool {
		return len(test.GetMatches(t, filepath.Join(c.gzipDir, timeDir, "*", "*.log.gz"))) == 0
	}, 20*time.Second, 100*time.Millisecond)

	for subdir, want := range wantByDir {
		archived := test.GetMatches(t, filepath.Join(c.archiveDir, subdir, "file-d_*.log.gz"))
		require.Len(t, archived, 1)

		got, err := os.ReadFile(archived[0])
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.Equal(t, c.Count, test.CountLines(t, c.resultPattern))
}
