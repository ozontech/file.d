package file

import (
	"bufio"
	"bytes"
	"io"
	"math"
	"mime"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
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
		compressedOffset := job.compressedOffset

		// copying is required due to sending to the `controller.In` to avoid a race
		// see [TestParallelOffsetsGetSet]
		offsets := job.offsets.Copy()

		if job.symlink != "" {
			sourceName = job.symlink
		}
		job.mu.Unlock()

		if isDone {
			logger.Panicf("job is done, why worker should work?")
		}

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

		var reader io.Reader = file
		var stream *gzipStream
		if job.mimeType == mimeTypeGzip && jobProvider.config.CompressedReadMode_ == compressedReadModeStream {
			stat, err := file.Stat()
			if err != nil {
				logger.Fatalf("file %d:%s stat error: %s", sourceID, sourceName, err)
			}

			stream = &gzipStream{
				file: file,
				pos:  compressedOffset,
				size: stat.Size(),
			}
			reader = stream
		} else if job.isCompressed {
			if isFileBeingWritten(file.Name()) {
				logger.Error("cannot process incomplete file. write in progress", zap.String("filename", file.Name()))
				jobProvider.doneJob(job)
				continue
			}

			// compressed files can't be seeked, so they are always re-read from the beginning;
			// drop the tail from the previous read, it will be read again
			if _, err := file.Seek(0, io.SeekStart); err != nil {
				logger.Fatalf("file %d:%s seek error: %s", sourceID, sourceName, err.Error())
			}
			job.tail = job.tail[:0]
			lastOffset = 0

			switch job.mimeType {
			case mimeTypeLz4:
				reader = lz4.NewReader(file)
			case mimeTypeGzip:
				gzipReader, err := gzip.NewReader(file)
				if err != nil {
					logger.Fatalf("can't create gzip reader for %s: %s", file.Name(), err)
				}
				reader = gzipReader
			case mimeTypeZstd:
				zstdReader, err := zstd.NewReader(file)
				if err != nil {
					logger.Fatalf("can't create zstd reader for %s: %s", file.Name(), err)
				}
				reader = zstdReader
			}
		}

		if job.isCompressed && stream == nil && len(offsets) > 0 {
			// skip processed lines cause we cannot use fseek on a compressed file
			minOffset := int64(math.MaxInt64)
			for _, offset := range offsets {
				if offset.Offset < minOffset {
					minOffset = offset.Offset
				}
			}
			for lastOffset+int64(readBufferSize) < minOffset {
				n, err := reader.Read(readBuf)
				lastOffset += int64(n)
				if err != nil {
					break
				}
			}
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
					break
				}
				if !(job.isCompressed && (err == io.EOF || err == io.ErrUnexpectedEOF)) {
					logger.Fatalf("file %d:%s read error, %s read=%d", sourceID, sourceName, err.Error(), n)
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
		job.mu.Lock()
		job.curOffset += readTotal
		if stream != nil {
			job.compressedOffset = stream.pos
		}
		job.mu.Unlock()

		err := w.processEOF(file, job, jobProvider, lastOffset+readTotal, stream)
		if err != nil {
			logger.Fatalf("file %d:%s stat error: %s", sourceID, sourceName, err.Error())
		}
	}
}

const (
	mimeTypeGzip = "application/gzip"
	mimeTypeZstd = "application/zstd"
	mimeTypeLz4  = "application/x-lz4"
)

var customMimeTypes = map[string]string{
	".gz":  mimeTypeGzip,
	".zst": mimeTypeZstd,
	".lz4": mimeTypeLz4,
}

func getMimeType(filename string) string {
	ext := strings.ToLower(filepath.Ext(filename))

	if mimeType, exists := customMimeTypes[ext]; exists {
		return mimeType
	}

	if mimeType := mime.TypeByExtension(ext); mimeType != "" {
		return mimeType
	}

	// Default for unknown types
	return "application/octet-stream"
}

func isFileBeingWritten(filePath string) bool {
	// Run the lsof command to check open file descriptors
	cmd := exec.Command("lsof", "-F", "a", "--", filePath)
	output, err := cmd.Output()
	if err != nil {
		return false
	}

	for line := range strings.SplitSeq(string(output), "\n") {
		// aw = opened for writing, au = opened for reading and writing
		if line == "aw" || line == "au" {
			return true
		}
	}

	return false
}

func (w *worker) processEOF(file *os.File, job *Job, jobProvider *jobProvider, totalOffset int64, stream *gzipStream) error {
	if stream != nil {
		job.eofReadInfo.setSize(stream.size)
	} else {
		stat, err := file.Stat()
		if err != nil {
			return err
		}
		job.eofReadInfo.setSize(stat.Size())

		if !job.isCompressed {
			// files truncated from time to time, after logs from file was processed.
			// Position > stat.Size() means that data was truncated and
			// caret pointer must be moved to start of file.
			if totalOffset > stat.Size() {
				jobProvider.truncateJob(job)
			}
		}
	}

	if job.eofReadInfo.getUnixNanoTimestamp() == 0 || job.eofReadInfo.getOffset() != totalOffset {
		// store info about event of end of file
		job.eofReadInfo.setUnixNanoTimestamp(xtime.GetInaccurateUnixNano())
		job.eofReadInfo.setOffset(totalOffset)
	}

	// Mark job as done till new lines has appeared.
	jobProvider.doneJob(job)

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

type gzipStream struct {
	file io.ReaderAt
	pos  int64
	size int64 // file size at the start of this pass

	br    bufio.Reader
	gz    gzip.Reader
	batch bytes.Buffer
}

func (s *gzipStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	for s.batch.Len() == 0 {
		if s.pos >= s.size {
			return 0, io.EOF
		}

		src := io.NewSectionReader(s.file, s.pos, s.size-s.pos)
		s.br.Reset(src)
		if err := s.gz.Reset(&s.br); err != nil {
			return 0, err
		}
		s.gz.Multistream(false)

		if _, err := s.batch.ReadFrom(&s.gz); err != nil {
			s.batch.Reset()
			return 0, err
		}

		bytesRead, err := src.Seek(0, io.SeekCurrent)
		if err != nil {
			s.batch.Reset()
			return 0, err
		}

		// Exclude bytes buffered from subsequent gzip members.
		s.pos += bytesRead - int64(s.br.Buffered())
	}

	return s.batch.Read(p)
}

/*{ meta-params
**`filename`**

**`symlink`**

**`inode`**
}*/
