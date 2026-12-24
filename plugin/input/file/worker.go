package file

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"mime"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/pipeline/metadata"
	k8s_meta "github.com/ozontech/file.d/plugin/input/k8s/meta"
	"github.com/ozontech/file.d/xtime"
	"github.com/pierrec/lz4/v4"

	"go.uber.org/zap"
)

type worker struct {
	maxEventSize       int
	cutOffEventByLimit bool

	criticalErrorHandler pipeline.CriticalErrorHandler

	metaTemplater *metadata.MetaTemplater
	needK8sMeta   bool
}

type inputer interface {
	// In processes event and returns it seq number.
	In(sourceID pipeline.SourceID, sourceName string, offset pipeline.Offsets, data []byte, isNewSource bool, meta metadata.MetaData) uint64
	IncReadOps()
	IncMaxEventSizeExceeded(lvs ...string)
}

func (w *worker) start(inputController inputer, jobProvider *jobProvider, readBufferSize int, logger *zap.SugaredLogger) {
	for metaParam := range jobProvider.config.Meta {
		if strings.Contains(metaParam, "k8s") {
			w.needK8sMeta = true
			break
		}
	}
	go w.work(inputController, jobProvider, readBufferSize, logger)
}

func (w *worker) work(controller inputer, jobProvider *jobProvider, readBufferSize int, logger *zap.SugaredLogger) {
	if w.criticalErrorHandler == nil {
		w.criticalErrorHandler = pipeline.NoopCriticalErrorHandler
	}

	accumBuf := make([]byte, 0, readBufferSize)
	readBuf := make([]byte, readBufferSize)
	shouldCheckMax := w.maxEventSize != 0
	for {
		job := <-jobProvider.jobsChan
		if job == nil {
			return
		}
		job.mu.Lock()
		file := job.file
		isDone := job.isDone
		isVirgin := job.isVirgin
		sourceID := job.sourceID
		sourceName := job.filename
		skipLine := job.shouldSkip.Load()
		lastOffset := job.curOffset

		// copying is required due to sending to the `controller.In` to avoid a race
		// see [TestParallelOffsetsGetSet]
		offsets := job.offsets.Copy()

		if job.symlink != "" {
			sourceName = job.symlink
		}
		job.mu.Unlock()

		if isDone {
			w.criticalErrorHandler.OnCriticalError(fmt.Errorf("job is done, why worker should work?"))
			return
		}

		isEOFReached := false
		readTotal := int64(0)
		scanned := int64(0)

		var metadataInfo metadata.MetaData
		if w.metaTemplater != nil {
			metaData, err := newMetaInformation(
				job.filename,
				job.symlink,
				job.inode,
				w.needK8sMeta,
			)
			if err != nil {
				logger.Error("cannot parse meta info", zap.Error(err))
			}
			metadataInfo, err = w.metaTemplater.Render(metaData)
			if err != nil {
				logger.Error("cannot render meta info", zap.Error(err))
			}
		}

		var reader io.Reader
		if job.mimeType == "application/x-lz4" {
			if isFileBeingWritten(file.Name()) {
				// lz4 does not support appending, so the file must be read only after a writer closes it
				logger.Errorf("cannot process incomplete file %q: write in progress", file.Name())
				time.Sleep(time.Second)
				jobProvider.continueJob(job)
				continue
			}
			lz4Reader := lz4.NewReader(file)
			if len(offsets) > 0 {
				// skip processed lines cause we cannot use fseek on a compressed file
				minOffset := int64(math.MaxInt64)
				for _, offset := range offsets {
					if offset.Offset < minOffset {
						minOffset = offset.Offset
					}
				}
				for lastOffset+int64(readBufferSize) < minOffset {
					n, err := lz4Reader.Read(readBuf)
					if err == io.EOF {
						break // End of file reached
					}
					lastOffset += int64(n)
				}
			}
			reader = lz4Reader
		} else {
			reader = file
		}

		// append the data of the old work, this happens when the event was not completely written to the file
		// for example: {"level": "info", "message": "some...
		// the end of the message can be added later and will be read in this iteration
		accumBuf = append(accumBuf[:0], job.tail...)
		for {
			n, err := reader.Read(readBuf)
			controller.IncReadOps()
			if err != nil {
				if (!job.isCompressed && err == io.EOF) || n == 0 {
					// cause lz4reader can return EOF and n > 0
					isEOFReached = true
					break
				}
				if !(job.isCompressed && (err == io.EOF || err == io.ErrUnexpectedEOF)) {
					// except EOF-errors on compressed file
					w.criticalErrorHandler.OnCriticalError(fmt.Errorf("file %d:%s read error, %s read=%d", sourceID, sourceName, err.Error(), n))
					return
				}
			}

			read := int64(n)
			readTotal += read
			buf := readBuf[:read]

			// readBuf parsing loop
			// It can contain either one long event that did not fit in the buffer, or many different events
			for len(buf) != 0 {
				// \n is a line separator, -1 means that the file doesn't have new valid logs
				pos := int64(bytes.IndexByte(buf, '\n'))

				// if this is not the end of the event
				if pos == -1 {
					scanned += int64(len(buf))
					break
				}
				line := buf[:pos+1]
				buf = buf[pos+1:]

				scanned += pos + 1

				// check if the event fits into the max size, otherwise skip the event
				if shouldCheckMax && !w.cutOffEventByLimit && len(accumBuf)+len(line) > w.maxEventSize {
					controller.IncMaxEventSizeExceeded(sourceName)
					skipLine = true
				}

				// skip first event because file may be opened while event isn't completely written.
				if skipLine {
					job.shouldSkip.Store(false)
					skipLine = false
				} else {
					inBuf := line
					// if some data have been accumulated then append the line to it
					if len(accumBuf) != 0 {
						accumBuf = append(accumBuf, line...)
						inBuf = accumBuf
					}

					job.lastEventSeq = controller.In(sourceID, sourceName, pipeline.NewOffsets(lastOffset+scanned, offsets), inBuf, isVirgin, metadataInfo)
				}
				// restore the line buffer
				accumBuf = accumBuf[:0]
			}

			// check the buffer size and limits to avoid OOM if event is long
			if shouldCheckMax && len(accumBuf) > w.maxEventSize {
				if !w.cutOffEventByLimit {
					continue
				}
				accumBuf = accumBuf[:w.maxEventSize]
			}
			accumBuf = append(accumBuf, buf...)
		}

		// tail of read is in accumBuf, save it
		job.tail = append(job.tail[:0], accumBuf...)
		job.curOffset += readTotal

		// check if file was truncated.
		if isEOFReached {
			err := w.processEOF(file, job, jobProvider, lastOffset+readTotal)
			if err != nil {
				w.criticalErrorHandler.OnCriticalError(fmt.Errorf("file %d:%s stat error: %s", sourceID, sourceName, err.Error()))
				return
			}
		} else {
			// put job in the end of queue.
			jobProvider.continueJob(job)
		}
	}
}

var customMimeTypes = map[string]string{
	".lz4": "application/x-lz4",
}

func getMimeType(filename string) string {
	ext := strings.ToLower(filepath.Ext(filename))

	if mimeType := mime.TypeByExtension(ext); mimeType != "" {
		return mimeType
	}

	// Try custom mapping
	if mimeType, exists := customMimeTypes[ext]; exists {
		return mimeType
	}

	// Default for unknown types
	return "application/octet-stream"
}

func isFileBeingWritten(filePath string) bool {
	// lsof lists the processes that have the file open together with the access
	// mode of each descriptor. We can't search the whole line for the "w" letter
	// because it may appear in the file path or in the process name.
	cmd := exec.Command("lsof", filePath)
	output, err := cmd.Output()
	if err != nil {
		// lsof failed (e.g. it isn't installed) or no process has the file open.
		// Assume the file isn't being written and can be processed.
		return false
	}

	for line := range strings.SplitSeq(string(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}

		// The FD column is the fourth one and contains the descriptor number
		// followed by an access mode: "r" (read), "w" (write) or "u" (read+write).
		fd := fields[3]
		if fd == "FD" {
			// skip the header line
			continue
		}

		mode := fd[len(fd)-1]
		if mode == 'w' || mode == 'u' {
			return true
		}
	}

	return false
}

func (w *worker) processEOF(file *os.File, job *Job, jobProvider *jobProvider, totalOffset int64) error {
	stat, err := file.Stat()
	if err != nil {
		return err
	}

	if !job.isCompressed {
		// files truncated from time to time, after logs from file was processed.
		// Position > stat.Size() means that data was truncated and
		// caret pointer must be moved to start of file.
		if totalOffset > stat.Size() {
			jobProvider.truncateJob(job)
		}
	}
	// Mark job as done till new lines has appeared.
	jobProvider.doneJob(job)

	if job.eofReadInfo.getUnixNanoTimestamp() == 0 || job.eofReadInfo.getOffset() != totalOffset {
		// store info about event of end of file
		job.eofReadInfo.setUnixNanoTimestamp(xtime.GetInaccurateUnixNano())
		job.eofReadInfo.setOffset(totalOffset)
	}

	return nil
}

type metaInformation struct {
	filename string
	symlink  string
	inode    uint64

	k8sMetadata *k8s_meta.K8sMetaInformation
}

func newMetaInformation(filename, symlink string, inode inodeID, parseK8sMeta bool) (metaInformation, error) {
	var k8sMetadata *k8s_meta.K8sMetaInformation
	if parseK8sMeta {
		metaData, err := k8s_meta.NewK8sMetaInformation(symlink)
		if err != nil {
			metaData, err = k8s_meta.NewK8sMetaInformation(filename)
			if err != nil {
				return metaInformation{}, err
			}
		}
		k8sMetadata = &metaData
	}

	return metaInformation{
		filename:    filename,
		symlink:     symlink,
		inode:       uint64(inode),
		k8sMetadata: k8sMetadata,
	}, nil
}

func (m metaInformation) GetData() map[string]any {
	data := map[string]any{
		"filename": m.filename,
		"symlink":  m.symlink,
		"inode":    m.inode,
	}

	if m.k8sMetadata != nil {
		data["pod_name"] = m.k8sMetadata.PodName
		data["namespace"] = m.k8sMetadata.Namespace
		data["container_name"] = m.k8sMetadata.ContainerName
		data["container_id"] = m.k8sMetadata.ContainerID
		data["pod"] = m.k8sMetadata.Pod
	} else {
		data["pod_name"] = nil
		data["namespace"] = nil
		data["container_name"] = nil
		data["container_id"] = nil
		data["pod"] = nil
	}

	return data
}

func (m metaInformation) GetCacheKey() uint64 {
	if m.k8sMetadata != nil {
		return metadata.Hash(
			m.k8sMetadata.PodName,
			m.k8sMetadata.Namespace,
			m.k8sMetadata.ContainerName,
			m.k8sMetadata.GetPodStatus(),
			m.k8sMetadata.GetUpdateTime().Format(time.RFC3339Nano),
		)
	}

	return metadata.Hash(
		m.filename,
		m.symlink,
		strconv.FormatUint(m.inode, 10),
	)
}

/*{ meta-params
**`filename`**

**`symlink`**

**`inode`**
}*/
