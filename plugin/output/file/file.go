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

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/cfg/substitution"
	"github.com/ozontech/file.d/fd"
	"github.com/ozontech/file.d/pipeline"
	"github.com/pierrec/lz4/v4"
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
	nextIdxByPath  map[string]int
	sealIdxFile    string // file with the next sealUp index per target path
	staticPath     string // staticPath is target_file if it has no dynamic fields

	sealUpTickerDone chan struct{} // closed when sealUpTicker goroutine returns
	SealUpCallback   func(string)

	mu sync.RWMutex
}

type activeFile struct {
	file *os.File
	name string
	dir  string // dir + slash
	ext  string // dot + ext + compression suffix when enabled

	compressor             compressor
	compressorReceivedData bool // true after the compressor accepts data, even if the file is still empty

	sealUpAt  time.Time // when the file is sealed up
	sealUpIdx int       // index in the name of the next sealed file

	mu sync.Mutex
}

type data struct {
	outBuf       []byte
	pathOps      []substitution.SubstitutionOp
	pathBuf      []byte
	eventsByPath map[string]*[]*pipeline.Event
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
	// > Time layout is added to targetFile after sealing up. Determines result file name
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
	p.nextIdxByPath = make(map[string]int)
	p.sealIdxFile = filepath.Join(prefixDir(p.config.TargetFile), "seal_idx.json")
	p.loadSealIdx()
	p.sealUpTickerDone = make(chan struct{})

	pathOps, err := substitution.ParseSubstitution(p.config.TargetFile, nil, p.logger.Desugar())
	if err != nil {
		p.logger.Fatalf("can't parse target file: %s", err)
	}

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
		p.openFiles[p.staticPath] = p.openActive(p.staticPath)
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
		if active.compressor != nil && active.compressorReceivedData {
			if err := active.compressor.Close(); err != nil {
				p.logger.Fatalf("can't finalize %s compressor for %s on stop: %s", p.config.Compression, active.file.Name(), err)
			}
		}
		if err := active.file.Close(); err != nil {
			p.logger.Fatalf("can't close file %s on stop: %s", active.file.Name(), err)
		}
	}
}

func (p *Plugin) Out(event *pipeline.Event) {
	p.batcher.Add(event)
}

// out writes the batch: into the single file or grouped by paths build from events.
func (p *Plugin) out(workerData *pipeline.WorkerData, batch *pipeline.Batch) {
	if *workerData == nil {
		d := &data{outBuf: make([]byte, 0, p.config.BatchSize_*p.avgEventSize)}
		if p.staticPath == "" {
			d.pathOps, _ = substitution.ParseSubstitution(p.config.TargetFile, nil, p.logger.Desugar())
			d.pathBuf = make([]byte, 0, len(p.config.TargetFile))
			d.eventsByPath = make(map[string]*[]*pipeline.Event)
		}
		*workerData = d
	}
	data := (*workerData).(*data)

	// large batch can grow outBuf a lot, don't keep it
	if cap(data.outBuf) > p.config.BatchSize_*p.avgEventSize {
		data.outBuf = make([]byte, 0, p.config.BatchSize_*p.avgEventSize)
	}

	if p.staticPath != "" {
		outBuf := data.outBuf[:0]
		batch.ForEach(func(event *pipeline.Event) {
			outBuf, _ = event.Encode(outBuf)
			outBuf = append(outBuf, byte('\n'))
		})
		data.outBuf = outBuf
		p.write(p.staticPath, outBuf)
		return
	}

	// groups events by paths
	batch.ForEach(func(event *pipeline.Event) {
		data.pathBuf = p.buildTargetPath(data.pathBuf[:0], data.pathOps, event)
		if events, ok := data.eventsByPath[string(data.pathBuf)]; ok {
			*events = append(*events, event)
			return
		}
		data.eventsByPath[string(data.pathBuf)] = &[]*pipeline.Event{event}
	})
	defer clear(data.eventsByPath)

	for path, events := range data.eventsByPath {
		outBuf := data.outBuf[:0]
		for _, event := range *events {
			outBuf, _ = event.Encode(outBuf)
			outBuf = append(outBuf, byte('\n'))
		}
		data.outBuf = outBuf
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
		if err := active.write(data); err != nil {
			p.logger.Fatalf("can't write into the file %s: %s", active.file.Name(), err)
		}
		p.mu.RUnlock()
		return
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	active, ok := p.openFiles[path]
	if !ok {
		active = p.openActive(path)
		p.openFiles[path] = active
	}
	if err := active.write(data); err != nil {
		p.logger.Fatalf("can't write into the file %s: %s", active.file.Name(), err)
	}
}

func (a *activeFile) write(data []byte) error {
	if a.compressor == nil {
		_, err := a.file.Write(data)
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	n, err := a.compressor.Write(data)
	if err == nil && n > 0 {
		a.compressorReceivedData = true
	}

	return err
}

func (p *Plugin) openActive(targetPath string) *activeFile {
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

	// rotated file may already be gone, moved or removed after seal, so the index
	// can't be recovered from the directory, reuse the cached one.
	if nextIdx, ok := p.nextIdxByPath[targetPath]; ok {
		active.sealUpIdx = nextIdx
	} else {
		active.sealUpIdx = p.nextSealUpIdx(active)
	}

	switch p.config.Compression {
	case "gzip":
		active.ext += ".gz"
	case "zstd":
		active.ext += ".zst"
	case "lz4":
		active.ext += ".lz4"
	}

	// reuse a current file after restart
	suffix := fileNameSeparator + active.name + active.ext
	matches, err := os.ReadDir(active.dir)
	if err != nil {
		p.logger.Panic(err)
	}

	for _, match := range matches {
		if !strings.HasSuffix(match.Name(), suffix) {
			continue
		}
		ts, err := strconv.ParseInt(strings.TrimSuffix(match.Name(), suffix), 10, 64)
		if err != nil {
			// skip other files that match the same suffix to avoid panic when parsing ts
			continue
		}

		current := filepath.Join(active.dir, match.Name())
		file, err := os.OpenFile(current, os.O_CREATE|os.O_APPEND|os.O_RDWR, os.FileMode(p.config.FileMode_))
		if err != nil {
			p.logger.Panicf("can't create file %s: %s", current, err)
		}

		active.compressor, err = p.getCompressor(file)
		if err != nil {
			_ = file.Close()
			p.logger.Panicf("can't create compression writer for %s: %s", file.Name(), err)
		}
		active.file = file
		active.sealUpAt = time.Unix(ts, 0).Add(p.config.RetentionInterval_)

		return active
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

	active.compressor, err = p.getCompressor(file)
	if err != nil {
		_ = file.Close()
		p.logger.Panicf("can't create compression writer for %s: %s", filePath, err)
	}
	active.file = file
	active.compressorReceivedData = false
	active.sealUpAt = now.Add(p.config.RetentionInterval_)
}

// sealUpExpired seals expired files and returns the delay until the next sealUp deadline.
func (p *Plugin) sealUpExpired(now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()

	next := p.config.RetentionInterval_
	idxChanged := false
	for path, active := range p.openFiles {
		if active.sealUpAt.After(now) {
			next = min(next, active.sealUpAt.Sub(now))
			continue
		}

		sealed := p.sealUpFile(now, active)

		if p.staticPath == "" {
			if !sealed {
				// empty file with dynamic path, so close and remove it, a new one is opened on the next write
				name := active.file.Name()
				if active.compressor != nil {
					if err := active.compressor.Close(); err != nil {
						p.logger.Panicf("can't finish compressed file %s: %s", name, err)
					}
					p.compressorPool.Put(active.compressor)
				}
				if err := active.file.Close(); err != nil {
					p.logger.Panicf("can't close empty file %s: %s", name, err)
				}
				if err := os.Remove(name); err != nil {
					p.logger.Panicf("can't remove empty file %s: %s", name, err)
				}
			}
			p.nextIdxByPath[path] = active.sealUpIdx
			idxChanged = true
			delete(p.openFiles, path)
			continue
		}

		if sealed {
			p.createNew(active, now)
			p.nextIdxByPath[path] = active.sealUpIdx
			idxChanged = true
		} else {
			// empty file with static path: keep writing into it, check on the next tick
			active.sealUpAt = now.Add(p.config.RetentionInterval_)
		}
		next = min(next, active.sealUpAt.Sub(now))
	}

	if idxChanged {
		p.saveSealIdx()
	}

	return next
}

// sealUpFile closes and renames the file: app.log -> app_<idx>_<time>.log, returns false for an empty file.
func (p *Plugin) sealUpFile(now time.Time, active *activeFile) bool {
	info, err := active.file.Stat()
	if err != nil {
		p.logger.Panicf("can't get info about file %s: %s", active.file.Name(), err)
	}
	if info.Size() == 0 && !active.compressorReceivedData {
		return false
	}

	if active.compressor != nil {
		if err := active.compressor.Close(); err != nil {
			p.logger.Panicf("can't finish compressed file %s: %s", active.file.Name(), err)
		}
		p.compressorPool.Put(active.compressor)
		active.compressor = nil
	}

	oldPath := active.file.Name()
	if err := active.file.Close(); err != nil {
		p.logger.Panicf("can't close file %s: %s", active.file.Name(), err)
	}

	name := fmt.Sprintf("%s%s%d%s%s%s", active.name, fileNameSeparator, active.sealUpIdx, fileNameSeparator, now.Format(p.config.TimeLayout), active.ext)
	newFilePath := filepath.Join(active.dir, name)
	if err := os.Rename(oldPath, newFilePath); err != nil {
		p.logger.Panicf("can't rename %s to %s: %s", oldPath, newFilePath, err)
	}
	active.sealUpIdx++

	p.logger.Infof("sealing file, newFilePath=%s", newFilePath)

	if p.SealUpCallback != nil {
		go p.SealUpCallback(newFilePath)
	}

	return true
}

// nextSealUpIdx returns the index for the next sealed file.
func (p *Plugin) nextSealUpIdx(active *activeFile) int {
	matches, err := os.ReadDir(active.dir)
	if err != nil {
		p.logger.Panic(err)
	}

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

	return idx + 1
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
				for _, field := range [...]string{"timestamp", "time", "ts"} {
					node := event.Root.Dig(field).AsString()
					if node == "" {
						continue
					}
					parsed, err := time.Parse(p.config.TimeLayout, node)
					if err != nil {
						continue
					}
					ts = parsed
					break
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

type compressor interface {
	io.WriteCloser
	Reset(io.Writer)
}

func (p *Plugin) newCompressor(w io.Writer) (compressor, error) {
	switch p.config.Compression {
	case "none":
		return nil, nil
	case "gzip":
		return gzip.NewWriterLevel(w, gzip.BestSpeed)
	case "zstd":
		return zstd.NewWriter(w, zstd.WithEncoderLevel(zstd.SpeedFastest))
	case "lz4":
		w := lz4.NewWriter(w)
		if err := w.Apply(lz4.BlockSizeOption(lz4.Block256Kb)); err != nil {
			return nil, err
		}
		return w, nil
	default:
		return nil, fmt.Errorf("unsupported compression %s", p.config.Compression)
	}
}

func (p *Plugin) getCompressor(w io.Writer) (compressor, error) {
	if p.config.Compression == "none" {
		return nil, nil
	}

	if v := p.compressorPool.Get(); v != nil {
		c := v.(compressor)
		c.Reset(w)
		return c, nil
	}

	return p.newCompressor(w)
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

func prefixDir(targetFile string) string {
	if idx := strings.IndexAny(targetFile, "$%"); idx != -1 {
		targetFile = targetFile[:idx]
	}
	return filepath.Dir(targetFile)
}
