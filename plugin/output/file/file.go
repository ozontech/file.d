package file

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/cfg/substitution"
	"github.com/ozontech/file.d/fd"
	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/xtime"
	"go.uber.org/zap"
)

/*{ introduction
It sends event batches into files.
}*/

type Plugable interface {
	Start(config pipeline.AnyConfig, params *pipeline.OutputPluginParams)
	Out(event *pipeline.Event)
	Stop()
}

type Plugin struct {
	controller   pipeline.OutputPluginController
	logger       *zap.SugaredLogger
	config       *Config
	avgEventSize int
	batcher      *pipeline.Batcher
	cancel       context.CancelFunc

	compressorPool sync.Pool
	openFiles      map[string]*activeFile
	nextIdxByPath  map[string]sealIndex
	nextIdxCleanup time.Time
	sealIdxFile    string // stores the next file index for each target path
	staticPath     string // empty when the path depends on event fields or dates
	pathOps        []substitution.SubstitutionOp

	sealUpTickerDone chan struct{} // closed when sealUpTicker goroutine returns
	SealUpCallback   func(string)

	mu sync.RWMutex
}

type activeFile struct {
	file *os.File
	name string // base name without the extension
	dir  string // dir + slash
	ext  string // dot + ext + compression suffix when enabled

	sealUpAt  time.Time // when the file is sealed up
	sealUpIdx int       // index in the name of the next sealed file

	mu sync.Mutex
}

type workerState struct {
	outBuf       []byte
	pathOps      []substitution.SubstitutionOp
	pathBuf      []byte
	eventsByPath map[string]*[]*pipeline.Event
}

type sealIndex struct {
	NextIdx    int   `json:"next_idx"`
	LastUsedAt int64 `json:"last_used_at"`
}

const (
	outPluginType = "file"

	fileNameSeparator = "_"
)

// ! config-params
// ^ config-params
type Config struct {
	// > @3@4@5@6
	// >
	// > File path to write events to.
	// > Until it's sealed up, the file is named with its creation unix time:
	// > `/var/log/file-d.log` -> `/var/log/1893445200_file-d.log`
	// >
	// > The path may contain `${field}` and `%y`, `%m`, `%d`.
	// > For example, if `target_file` is `/var/log/%y/%m/%d/${host}/file-d.log` file will be `/var/log/2006/01/02/host1/1893445200_file-d.log`
	// > Use only trusted or validated event fields in `target_file`. The plugin doesn't check field values for path traversal.
	// > Use a distinct `target_file` for each pipeline, plugins don't synchronize writes and rotation,
	// > so pipelines sharing a file will seal and overwrite each other's data.
	TargetFile string `json:"target_file" default:"/var/log/file-d.log"` // *

	// > @3@4@5@6
	// >
	// > How long to write a file before sealing it up.
	RetentionInterval  cfg.Duration `json:"retention_interval" default:"1h" parse:"duration"` // *
	RetentionInterval_ time.Duration

	// > @3@4@5@6
	// >
	// > Compressed files format.
	Compression string `json:"compression" default:"none" options:"none|gzip|zstd|lz4"` // *

	// > @3@4@5@6
	// >
	// > Compression level. Ignored if `compression` is `none`.
	CompressionLevel string `json:"compression_level" default:"fast" options:"fast|default|slow"` // *

	// > @3@4@5@6
	// >
	// > Event field to take the date from for `%y`, `%m`, `%d` in `target_file`.
	// > The value is parsed with `time_layout`. If the field is missing or its value can't be parsed, the current time is used.
	TimeField  cfg.FieldSelector `json:"time_field" default:"timestamp" parse:"selector"` // *
	TimeField_ []string

	// > @3@4@5@6
	// >
	// > Time layout is added to targetFile after sealing up. Determines result file name.
	// > It is also used to parse the `time_field` value.
	TimeLayout string `json:"time_layout" default:"01-02-2006_15:04:05"` // *

	// > @3@4@5@6
	// >
	// > How much workers will be instantiated to send batches.
	WorkersCount  cfg.Expression `json:"workers_count" default:"gomaxprocs*4" parse:"expression"` // *
	WorkersCount_ int

	// > @3@4@5@6
	// >
	// > Maximum quantity of events to pack into one batch.
	BatchSize  cfg.Expression `json:"batch_size" default:"capacity/4" parse:"expression"` // *
	BatchSize_ int

	// > @3@4@5@6
	// >
	// > A minimum size of events in a batch to send.
	// > If both batch_size and batch_size_bytes are set, they will work together.
	BatchSizeBytes  cfg.Expression `json:"batch_size_bytes" default:"0" parse:"expression"` // *
	BatchSizeBytes_ int

	// > @3@4@5@6
	// >
	// > After this timeout batch will be sent even if batch isn't completed.
	BatchFlushTimeout  cfg.Duration `json:"batch_flush_timeout" default:"1s" parse:"duration"` // *
	BatchFlushTimeout_ time.Duration

	// > @3@4@5@6
	// >
	// > File mode for log files
	FileMode  cfg.Base8 `json:"file_mode" default:"0666" parse:"base8"` // *
	FileMode_ int64

	// > @3@4@5@6
	// >
	// > After a write error, fall with a non-zero exit code or skip the batch.
	FatalOnFailedWrite bool `json:"fatal_on_failed_write" default:"true"` // *

	// > @3@4@5@6
	// >
	// > The max amount of opened files for dynamic paths. Zero disables the limit.
	// > When `max_files` is exceeded, the plugin seals the file with the earliest rotation time before opening a new path.
	// > Also, it checks your system's file descriptors limit: `ulimit -n`.
	MaxFiles int `json:"max_files" default:"16384"` // *

	// > @3@4@5@6
	// >
	// > How long to keep file indexes for inactive paths. Zero disables cleanup.
	SealIdxTTL  cfg.Duration `json:"seal_idx_ttl" default:"0s" parse:"duration"` // *
	SealIdxTTL_ time.Duration
}

func init() {
	fd.DefaultPluginRegistry.RegisterOutput(&pipeline.PluginStaticInfo{
		Type:    outPluginType,
		Factory: Factory,
	})
}

func Factory() (pipeline.AnyPlugin, pipeline.AnyConfig) {
	return &Plugin{}, &Config{}
}

func (p *Plugin) Start(config pipeline.AnyConfig, params *pipeline.OutputPluginParams) {
	p.controller = params.Controller
	p.logger = params.Logger
	p.config = config.(*Config)
	p.avgEventSize = params.PipelineSettings.AvgEventSize
	p.openFiles = make(map[string]*activeFile)
	p.nextIdxByPath = make(map[string]sealIndex)
	p.nextIdxCleanup = time.Time{}
	p.sealIdxFile = filepath.Join(prefixDir(p.config.TargetFile), "seal_idx_"+params.PipelineName+".json")
	p.loadSealIdx()
	p.sealUpTickerDone = make(chan struct{})

	pathOps, err := substitution.ParseSubstitution(p.config.TargetFile, nil, p.logger.Desugar())
	if err != nil {
		p.logger.Fatalf("can't parse target file: %s", err)
	}
	p.pathOps = pathOps

	hasDynamicFields := false
	for _, op := range pathOps {
		if op.Kind == substitution.SubstitutionOpKindField {
			hasDynamicFields = true
		}
		if op.Kind == substitution.SubstitutionOpKindRaw && strings.Contains(op.Data[0], "%") {
			raw := op.Data[0]
			if strings.Count(raw, "%") != strings.Count(raw, "%y")+strings.Count(raw, "%m")+strings.Count(raw, "%d") {
				p.logger.Fatalf("only %%y, %%m, %%d are supported after %% in target_file: %s", p.config.TargetFile)
			}
			hasDynamicFields = true
		}
	}

	p.batcher = pipeline.NewBatcher(pipeline.BatcherOptions{
		PipelineName:   params.PipelineName,
		OutputType:     outPluginType,
		OutFn:          p.out,
		Controller:     p.controller,
		Workers:        p.config.WorkersCount_,
		BatchSizeCount: p.config.BatchSize_,
		BatchSizeBytes: p.config.BatchSizeBytes_,
		FlushTimeout:   p.config.BatchFlushTimeout_,
		MetricCtl:      params.MetricCtl,
	})

	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel

	if !hasDynamicFields {
		p.staticPath = string(p.buildTargetPath(nil, pathOps, nil))
		p.openFiles[p.staticPath] = p.openActive(p.staticPath, false)
	}

	go func() {
		defer close(p.sealUpTickerDone)
		p.fileSealUpTicker(ctx)
	}()

	p.batcher.Start(ctx)
}

func (p *Plugin) Stop() {
	p.batcher.Stop()
	p.cancel()
	<-p.sealUpTickerDone

	for _, active := range p.openFiles {
		if err := active.file.Close(); err != nil {
			p.logger.Errorf("can't close file %s on stop: %s", active.file.Name(), err)
		}
	}
}

func (p *Plugin) Out(event *pipeline.Event) {
	p.batcher.Add(event)
}

// out writes the batch: into the single file or grouped by paths build from events.
func (p *Plugin) out(workerData *pipeline.WorkerData, batch *pipeline.Batch) {
	if *workerData == nil {
		state := &workerState{outBuf: make([]byte, 0, p.config.BatchSize_*p.avgEventSize)}
		if p.staticPath == "" {
			state.pathOps = substitution.CloneOps(p.pathOps)
			state.pathBuf = make([]byte, 0, len(p.config.TargetFile))
			state.eventsByPath = make(map[string]*[]*pipeline.Event)
		}
		*workerData = state
	}
	state := (*workerData).(*workerState)

	// large batch can grow outBuf a lot, don't keep it
	if cap(state.outBuf) > p.config.BatchSize_*p.avgEventSize {
		state.outBuf = make([]byte, 0, p.config.BatchSize_*p.avgEventSize)
	}

	if p.staticPath != "" {
		outBuf := state.outBuf[:0]
		batch.ForEach(func(event *pipeline.Event) {
			outBuf, _ = event.Encode(outBuf)
			outBuf = append(outBuf, byte('\n'))
		})
		state.outBuf = outBuf
		p.write(p.staticPath, outBuf)
		return
	}

	// groups events by paths
	batch.ForEach(func(event *pipeline.Event) {
		state.pathBuf = p.buildTargetPath(state.pathBuf[:0], state.pathOps, event)
		if events, ok := state.eventsByPath[string(state.pathBuf)]; ok {
			*events = append(*events, event)
			return
		}
		state.eventsByPath[string(state.pathBuf)] = &[]*pipeline.Event{event}
	})
	defer clear(state.eventsByPath)

	for path, events := range state.eventsByPath {
		outBuf := state.outBuf[:0]
		for _, event := range *events {
			outBuf, _ = event.Encode(outBuf)
			outBuf = append(outBuf, byte('\n'))
		}
		state.outBuf = outBuf
		p.write(path, outBuf)
	}
}

func (p *Plugin) fileSealUpTicker(ctx context.Context) {
	delay := p.sealUpExpired(time.Now())
	for {
		timer := time.NewTimer(delay)
		select {
		case t := <-timer.C:
			delay = p.sealUpExpired(t)
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}

func (p *Plugin) write(path string, data []byte) {
	p.mu.RLock()
	if active, ok := p.openFiles[path]; ok {
		if err := p.appendToFile(active, data); err != nil {
			p.onWriteError(active, err)
		}
		p.mu.RUnlock()
		return
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	active, ok := p.openFiles[path]
	if !ok {
		idxChanged := false
		if p.config.MaxFiles > 0 && len(p.openFiles) >= p.config.MaxFiles {
			var oldestPath string
			var oldest *activeFile

			for filePath, file := range p.openFiles {
				if oldest == nil || file.sealUpAt.Before(oldest.sealUpAt) {
					oldestPath = filePath
					oldest = file
				}
			}

			p.logger.Warnf("max_files=%d exceeded, sealing the file with the earliest rotation time: %s", p.config.MaxFiles, oldestPath)
			idxChanged = p.sealUpFile(xtime.GetInaccurateTime(), oldest, nil, oldestPath)
		}
		active = p.openActive(path, idxChanged)
		p.openFiles[path] = active
	}
	if err := p.appendToFile(active, data); err != nil {
		p.onWriteError(active, err)
	}
}

func (p *Plugin) appendToFile(active *activeFile, data []byte) error {
	if p.config.Compression == "none" {
		_, err := active.file.Write(data)
		return err
	}

	active.mu.Lock()
	defer active.mu.Unlock()

	size, err := active.file.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}

	c, err := p.getCompressor(active.file)
	if err != nil {
		return err
	}
	defer p.compressorPool.Put(c)

	if _, err := c.Write(data); err != nil {
		return active.rollbackWrite(c, size, err)
	}
	if err := c.Close(); err != nil {
		return active.rollbackWrite(c, size, err)
	}

	return nil
}

func (a *activeFile) rollbackWrite(c compressor, size int64, writeErr error) error {
	c.Reset(a.file)
	if err := a.file.Truncate(size); err != nil {
		return errors.Join(writeErr, err)
	}
	return writeErr
}

func (p *Plugin) openActive(targetPath string, idxChanged bool) *activeFile {
	dir, nameWithExt := filepath.Split(targetPath)
	ext := filepath.Ext(nameWithExt)

	active := &activeFile{
		dir:  dir,
		name: strings.TrimSuffix(nameWithExt, ext),
		ext:  ext,
	}

	if err := os.MkdirAll(active.dir, os.ModePerm); err != nil {
		p.logger.Fatalf("can't create target dir %s: %s", active.dir, err)
	}

	matches, err := os.ReadDir(active.dir)
	if err != nil {
		p.logger.Panic(err)
	}
	active.sealUpIdx = p.nextSealUpIdx(active, targetPath, matches)

	switch p.config.Compression {
	case "gzip":
		active.ext += ".gz"
	case "zstd":
		active.ext += ".zst"
	case "lz4":
		active.ext += ".lz4"
	}

	// the last batch may be incomplete after a restart. Seal previous files before writing
	initialIdx := active.sealUpIdx
	suffix := fileNameSeparator + active.name + active.ext
	for _, match := range matches {
		if match.IsDir() {
			continue
		}
		ts, ok := strings.CutSuffix(match.Name(), suffix)
		if !ok {
			continue
		}
		if _, err := strconv.ParseInt(ts, 10, 64); err != nil {
			// skip other files that match the same suffix to avoid panic when parsing ts
			continue
		}
		info, err := match.Info()
		if err != nil {
			p.logger.Panicf("can't get info about file %s: %s", filepath.Join(active.dir, match.Name()), err)
		}
		p.sealUpFile(xtime.GetInaccurateTime(), active, info, targetPath)
	}

	if idxChanged || active.sealUpIdx != initialIdx {
		p.saveSealIdx()
	}

	p.createNew(active, time.Now())
	return active
}

func (p *Plugin) createNew(active *activeFile, now time.Time) {
	filePath := fmt.Sprintf("%s%d%s%s%s", active.dir, now.Unix(), fileNameSeparator, active.name, active.ext)
	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_APPEND|os.O_RDWR, os.FileMode(p.config.FileMode_))
	if err != nil {
		p.logger.Panicf("can't create file %s: %s", filePath, err)
	}

	active.file = file
	active.sealUpAt = now.Add(p.config.RetentionInterval_)
}

// sealUpExpired seals expired files and returns the delay until the next sealUp deadline.
func (p *Plugin) sealUpExpired(now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()

	next := p.config.RetentionInterval_
	idxChanged := false

	if ttl := p.config.SealIdxTTL_; p.staticPath == "" && ttl > 0 {
		if !now.Before(p.nextIdxCleanup) {
			cutoff := now.Add(-ttl).Unix()

			for path, idx := range p.nextIdxByPath {
				if idx.LastUsedAt > cutoff {
					continue
				}
				if _, open := p.openFiles[path]; !open {
					delete(p.nextIdxByPath, path)
					idxChanged = true
				}
			}
			p.nextIdxCleanup = now.Add(ttl)
		}

		next = min(next, p.nextIdxCleanup.Sub(now))
	}

	for path, active := range p.openFiles {
		if active.sealUpAt.After(now) {
			next = min(next, active.sealUpAt.Sub(now))
			continue
		}
		idxChanged = p.sealUpFile(now, active, nil, path)
	}

	if idxChanged {
		p.saveSealIdx()
	}

	return next
}

// sealUpFile closes and renames the file: app.log -> app_<idx>_<time>.log, returns false for an empty file.
func (p *Plugin) sealUpFile(now time.Time, active *activeFile, info os.FileInfo, path string) bool {
	if active.file != nil {
		var err error
		info, err = active.file.Stat()
		if err != nil {
			p.logger.Panicf("can't get info about file %s: %s", active.file.Name(), err)
		}
		if info.Size() == 0 && p.staticPath != "" {
			active.sealUpAt = now.Add(p.config.RetentionInterval_)
			return false
		}
		if err := active.file.Close(); err != nil {
			p.logger.Panicf("can't close file %s: %s", active.file.Name(), err)
		}
	}

	oldPath := filepath.Join(active.dir, info.Name())
	if info.Size() == 0 {
		if err := os.Remove(oldPath); err != nil {
			p.logger.Panicf("can't remove empty file %s: %s", oldPath, err)
		}
		if active.file == nil {
			return false
		}
	} else {
		sealedName := fmt.Sprintf("%s%s%d%s%s%s", active.name, fileNameSeparator, active.sealUpIdx, fileNameSeparator, now.Format(p.config.TimeLayout), active.ext)
		sealedPath := filepath.Join(active.dir, sealedName)
		if err := os.Rename(oldPath, sealedPath); err != nil {
			p.logger.Panicf("can't rename %s to %s: %s", oldPath, sealedPath, err)
		}
		active.sealUpIdx++

		p.logger.Infof("sealing file, newFilePath=%s", sealedPath)

		if p.SealUpCallback != nil {
			go p.SealUpCallback(sealedPath)
		}
	}

	if active.file != nil {
		if p.staticPath == "" {
			delete(p.openFiles, path)
		} else {
			p.createNew(active, now)
		}
	}

	p.nextIdxByPath[path] = sealIndex{
		NextIdx:    active.sealUpIdx,
		LastUsedAt: now.Unix(),
	}

	return true
}

// nextSealUpIdx returns the index for the next sealed file.
func (p *Plugin) nextSealUpIdx(active *activeFile, targetPath string, matches []os.DirEntry) int {
	prefix := active.name + fileNameSeparator
	idx := 0
	for _, match := range matches {
		name := match.Name()
		// sealed up files can be compressed, so ext may be followed by a compression suffix
		if !strings.HasPrefix(name, prefix) || !strings.Contains(name[len(prefix):], active.ext) {
			continue
		}
		i, _, _ := strings.Cut(name[len(prefix):], fileNameSeparator)
		maxIdx, err := strconv.Atoi(i)
		if err != nil {
			continue
		}
		if maxIdx > idx {
			idx = maxIdx
		}
	}

	return max(p.nextIdxByPath[targetPath].NextIdx, idx+1)
}

var dateLayouts = map[byte]string{'y': "2006", 'm': "01", 'd': "02"}

// buildTargetPath builds the file path for the event from target_file.
func (p *Plugin) buildTargetPath(dst []byte, pathOps []substitution.SubstitutionOp, event *pipeline.Event) []byte {
	var ts time.Time
	for _, op := range pathOps {
		switch op.Kind {
		case substitution.SubstitutionOpKindRaw:
			raw := op.Data[0]
			if ts.IsZero() && strings.Contains(raw, "%") {
				node := event.Root.Dig(p.config.TimeField_...).AsString()
				if parsed, err := time.Parse(p.config.TimeLayout, node); err == nil {
					ts = parsed
				} else {
					ts = xtime.GetInaccurateTime()
				}
			}
			if len(dst) > 0 && dst[len(dst)-1] == '/' && strings.HasPrefix(raw, "/") {
				raw = raw[1:]
			}

			for {
				before, after, ok := strings.Cut(raw, "%")
				dst = append(dst, before...)
				if !ok {
					break
				}
				dst = ts.AppendFormat(dst, dateLayouts[after[0]])
				raw = after[1:]
			}
		case substitution.SubstitutionOpKindField:
			node := event.Root.Dig(op.Data...)
			// pass only bool, str, num types
			if node.IsNil() || !(node.IsString() || node.IsNumber() || node.IsTrue() || node.IsFalse()) {
				continue
			}

			start := len(dst)
			dst = append(dst, node.AsString()...)

			// filters change the value in place, so it's applied to its copy in dst
			value := dst[start:]
			for _, filter := range op.Filters {
				value = filter.Apply(value, value)
			}
			dst = append(dst[:start], value...)
		}
	}

	return dst
}

func (p *Plugin) loadSealIdx() {
	data, err := os.ReadFile(p.sealIdxFile)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		p.logger.Warnf("can't read seal index file %s: %s", p.sealIdxFile, err)
		return
	}
	if err := json.Unmarshal(data, &p.nextIdxByPath); err != nil {
		p.logger.Warnf("can't parse seal index file %s: %s", p.sealIdxFile, err)
	}
}

func (p *Plugin) saveSealIdx() {
	data, err := json.Marshal(p.nextIdxByPath)
	if err != nil {
		p.logger.Errorf("can't marshal seal index state: %s", err)
		return
	}
	if err := os.WriteFile(p.sealIdxFile, data, 0o644); err != nil {
		p.logger.Errorf("can't write seal index state %s: %s", p.sealIdxFile, err)
	}
}

func (p *Plugin) onWriteError(active *activeFile, err error) {
	if p.config.FatalOnFailedWrite {
		p.logger.Fatalf("can't write into the file %s: %s", active.file.Name(), err)
	}
	p.logger.Errorf("can't write into the file %s: %s", active.file.Name(), err)
}

func prefixDir(targetFile string) string {
	if idx := strings.IndexAny(targetFile, "$%"); idx != -1 {
		targetFile = targetFile[:idx]
	}
	return filepath.Dir(targetFile)
}
