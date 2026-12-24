package file

import (
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bmatcuk/doublestar/v4"
	"github.com/ozontech/file.d/logger"
	"github.com/ozontech/file.d/metric"
	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/xtime"
	"github.com/rjeczalik/notify"
	"go.uber.org/zap"
)

const (
	maintenanceResultError   = 0
	maintenanceResultNotDone = 1
	maintenanceResultResumed = 2
	maintenanceResultDeleted = 3
	maintenanceResultNoop    = 4
	maintenanceResultMoved   = 5
)

type jobProvider struct {
	config   *Config
	watcher  *watcher
	offsetDB *offsetDB

	isStarted atomic.Bool

	jobs     map[pipeline.SourceID]*Job
	jobsMu   *sync.RWMutex
	jobsChan chan *Job
	jobsLog  []string

	symlinks   map[inodeID]string
	symlinksMu *sync.Mutex

	jobsDone *atomic.Int32

	loadedOffsets fpOffsets

	stopSaveOffsetsCh chan bool
	stopReportCh      chan bool
	stopMaintenanceCh chan bool

	// some debugging stuff

	offsetsCommitted *atomic.Int64
	logger           *zap.SugaredLogger

	// provider metrics
	possibleOffsetCorruptionMetric *metric.Counter
	errorOpenFileMetric            *metric.Counter
	numberOfCurrentJobsMetric      *metric.Gauge
}

type Job struct {
	file         *os.File
	mimeType     string
	isCompressed bool
	inode        inodeID
	sourceID     pipeline.SourceID // some value to distinguish jobs with same inode
	filename     string
	symlink      string
	curOffset    int64  // offset to not call Seek() everytime
	tail         []byte // some data of a new line read by worker, to not seek backwards to read from line start

	// compressed stream reading state
	compressedOffset int64
	memberBytesRead  int64

	ignoreEventsLE uint64 // events with seq id less or equal than this should be ignored in terms offset commitment
	lastEventSeq   uint64
	eofReadInfo    eofInfo // timestamp of last EOF event

	isVirgin   bool // it should be set to false if job hits isDone=true at the first time
	isDone     bool
	shouldSkip atomic.Bool

	// offsets is a sliceMap of streamName to offset.
	// Unlike map[string]int, sliceMap can work with mutable strings when using unsafe conversion from []byte.
	// Also it is likely not slower than map implementation for 1-2 streams case.
	offsets pipeline.SliceMap

	mu *sync.Mutex
}

func (j *Job) seek(offset int64, whence int, hint string) {
	if j.isCompressed {
		return
	}

	n, err := j.file.Seek(offset, whence)
	if err != nil {
		logger.Infof("file seek error hint=%s, name=%s, err=%s", hint, j.filename, err.Error())
	}
	j.curOffset = n
}

// eofInfo tracks end-of-file state for read operations.
// Used to determine when files can be safely removed after processing.
type eofInfo struct {
	timestamp atomic.Int64
	offset    atomic.Int64
	size      atomic.Int64
}

func (e *eofInfo) setTimestamp(t time.Time) {
	e.timestamp.Store(t.UnixNano())
}

func (e *eofInfo) getTimestamp() time.Time {
	nanos := e.timestamp.Load()
	return time.Unix(0, nanos)
}

// setUnixNanoTimestamp sets timestamp in seconds
func (e *eofInfo) setUnixNanoTimestamp(nanos int64) {
	e.timestamp.Store(nanos)
}

// getUnixNanoTimestamp returns timestamp in seconds
func (e *eofInfo) getUnixNanoTimestamp() int64 {
	return e.timestamp.Load()
}

func (e *eofInfo) setOffset(offset int64) {
	e.offset.Store(offset)
}

func (e *eofInfo) getOffset() int64 {
	return e.offset.Load()
}

func (e *eofInfo) setSize(size int64) {
	e.size.Store(size)
}

func (e *eofInfo) getSize() int64 {
	return e.size.Load()
}

type inodeID uint64

type symlinkInfo struct {
	filename string
	inode    inodeID
}

type metricCollection struct {
	possibleOffsetCorruptionMetric *metric.Counter
	errorOpenFileMetric            *metric.Counter
	notifyChannelLengthMetric      *metric.Gauge
	numberOfCurrentJobsMetric      *metric.Gauge
}

func newMetricCollection(
	possibleOffsetCorruptionMetric, errorOpenFileMetric *metric.Counter,
	notifyChannelLengthMetric *metric.Gauge, numberOfCurrentJobsMetric *metric.Gauge,
) *metricCollection {
	return &metricCollection{
		possibleOffsetCorruptionMetric: possibleOffsetCorruptionMetric,
		errorOpenFileMetric:            errorOpenFileMetric,
		notifyChannelLengthMetric:      notifyChannelLengthMetric,
		numberOfCurrentJobsMetric:      numberOfCurrentJobsMetric,
	}
}

func NewJobProvider(config *Config, metrics *metricCollection, sugLogger *zap.SugaredLogger) *jobProvider {
	jp := &jobProvider{
		config:   config,
		offsetDB: newOffsetDB(config.OffsetsFile, config.OffsetsFileTmp),

		jobs:     make(map[pipeline.SourceID]*Job, config.MaxFiles),
		jobsDone: &atomic.Int32{},
		jobsMu:   &sync.RWMutex{},
		jobsChan: make(chan *Job, config.MaxFiles),
		jobsLog:  make([]string, 0, 16),

		symlinks:   make(map[inodeID]string),
		symlinksMu: &sync.Mutex{},

		offsetsCommitted: &atomic.Int64{},

		stopSaveOffsetsCh: make(chan bool, 1), // non-zero channel cause we don't wanna wait goroutine to stop
		stopReportCh:      make(chan bool, 1), // non-zero channel cause we don't wanna wait goroutine to stop
		stopMaintenanceCh: make(chan bool, 1), // non-zero channel cause we don't wanna wait goroutine to stop

		logger:                         sugLogger,
		possibleOffsetCorruptionMetric: metrics.possibleOffsetCorruptionMetric,
		errorOpenFileMetric:            metrics.errorOpenFileMetric,
		numberOfCurrentJobsMetric:      metrics.numberOfCurrentJobsMetric,
	}

	currentDir, err := os.Getwd()
	if err != nil {
		jp.logger.Errorf("cannot get current dir: %s", err.Error())
		return nil
	}

	if len(config.Paths.Include) == 0 {
		watchDir := config.WatchingDir
		if !filepath.IsAbs(watchDir) {
			if watchDir == "*" {
				watchDir = filepath.Join(currentDir, "")
			} else {
				watchDir = filepath.Join(currentDir, watchDir)
			}
		}

		if config.DirPattern == "*" {
			config.Paths.Include = append(
				config.Paths.Include,
				filepath.Join(watchDir, "**", config.FilenamePattern),
			)
		} else {
			config.Paths.Include = append(
				config.Paths.Include,
				filepath.Join(watchDir, config.DirPattern, config.FilenamePattern),
			)
		}
	}

	config.Paths.Include = jp.resolvePathsToAbs(config.Paths.Include, currentDir)
	config.Paths.Exclude = jp.resolvePathsToAbs(config.Paths.Exclude, currentDir)
	jp.resolveMoveToDir()

	jp.watcher = NewWatcher(
		config.WatchingDir,
		config.Paths,
		jp.processNotification,
		config.ShouldWatchChanges,
		metrics.notifyChannelLengthMetric,
		sugLogger,
	)

	return jp
}

func (jp *jobProvider) resolvePathsToAbs(paths []string, currentDir string) []string {
	for i, pattern := range paths {
		if filepath.IsAbs(pattern) {
			continue
		}
		paths[i] = filepath.Join(currentDir, pattern)
	}
	return paths
}

func (jp *jobProvider) resolveMoveToDir() {
	if jp.config.MoveToDir == "" {
		return
	}
	if jp.config.MoveFilenamePattern != "" {
		if _, err := doublestar.PathMatch(jp.config.MoveFilenamePattern, "."); err != nil {
			jp.logger.Fatalf("wrong move_filename_pattern %s: %s", jp.config.MoveFilenamePattern, err)
		}
	}

	moveToDir, err := filepath.Abs(jp.config.MoveToDir)
	if err != nil {
		jp.logger.Fatalf("can't get absolute path for move_to_dir %s: %s", jp.config.MoveToDir, err)
	}
	moveToDir = filepath.Clean(moveToDir)
	jp.config.MoveToDir = moveToDir

	if prefix, _, ok := strings.Cut(moveToDir, "%"); ok {
		if strings.Count(moveToDir, "%") != strings.Count(moveToDir, "%y")+
			strings.Count(moveToDir, "%m")+strings.Count(moveToDir, "%d") {
			jp.logger.Fatalf("only %%y, %%m, %%d are supported after %% in move_to_dir: %s", moveToDir)
		}
		moveToDir = filepath.Dir(prefix)
	}

	if err = os.MkdirAll(moveToDir, os.ModePerm); err != nil {
		jp.logger.Fatalf("can't create move_to_dir %s: %s", moveToDir, err)
	}

	moveToDirWithSep := moveToDir + string(os.PathSeparator)

	// moved files must not be read again, so an excluded move_to_dir is fine
	moveToDirExcluded := false
	for _, exclude := range jp.config.Paths.Exclude {
		excludeBase, _ := doublestar.SplitPattern(exclude)
		if strings.HasPrefix(moveToDirWithSep, filepath.Clean(excludeBase)+string(os.PathSeparator)) {
			moveToDirExcluded = true
			break
		}
	}

	if !moveToDirExcluded {
		for _, include := range jp.config.Paths.Include {
			base, _ := doublestar.SplitPattern(include)
			if strings.HasPrefix(moveToDirWithSep, filepath.Clean(base)+string(os.PathSeparator)) {
				jp.logger.Fatalf(
					"move_to_dir %s is inside watched path %s, moved files will be read again",
					moveToDir,
					filepath.Clean(base),
				)
			}
		}
	}
}

func (jp *jobProvider) start() {
	jp.logger.Infof("starting job provider persistence mode=%s", jp.config.PersistenceMode)
	if jp.config.OffsetsOp_ == offsetsOpContinue {
		offsets, err := jp.offsetDB.load()
		if err != nil {
			logger.Panicf("can't load offsets: %s", err.Error())
		}
		jp.loadedOffsets = offsets
	}

	jp.watcher.start()

	if jp.config.PersistenceMode_ == persistenceModeAsync {
		go jp.saveOffsetsCyclic(jp.config.AsyncInterval_)
	}

	jp.isStarted.Store(true)

	go jp.reportStats()
	go jp.maintenance()
}

func (jp *jobProvider) stop() {
	jp.stopReportCh <- true
	jp.stopMaintenanceCh <- true
	if jp.config.PersistenceMode_ == persistenceModeAsync {
		jp.stopSaveOffsetsCh <- true
	}

	jp.watcher.stop()

	jp.logger.Infof("saving last known offsets...")
	jp.offsetDB.save(jp.jobs, jp.jobsMu)
}

func (jp *jobProvider) commit(event *pipeline.Event) {
	streamName := pipeline.StreamName(pipeline.ByteToStringUnsafe(event.StreamNameBytes()))

	jp.jobsMu.RLock()
	job, has := jp.jobs[event.SourceID]
	jp.jobsMu.RUnlock()

	if !has {
		return
	}

	job.mu.Lock()
	// commit offsets only not ignored AND regular events
	if (!event.IsRegularKind() && !event.IsChildParentKind()) || event.SeqID <= job.ignoreEventsLE {
		job.mu.Unlock()
		return
	}

	value, has := job.offsets.Get(streamName)
	if value >= event.Offset {
		defer job.mu.Unlock()
		jp.logger.Panicf("offset corruption: committing=%d, current=%d, event id=%d, source=%d:%s", event.Offset, value, event.SeqID, event.SourceID, event.SourceName)
	}

	if value == 0 && event.Offset >= 16*1024*1024 {
		jp.possibleOffsetCorruptionMetric.Inc()
		jp.logger.Errorf("it maybe an offset corruption: committing=%d, current=%d, event id=%d, source=%d:%s", event.Offset, value, event.SeqID, event.SourceID, event.SourceName)
	}

	// streamName isn't actually a string, but unsafe []byte, so copy it when adding to the sliceMap
	if has {
		job.offsets.Set(streamName, event.Offset)
	} else {
		streamNameCopy := pipeline.StreamName(event.StreamNameBytes())
		job.offsets.Set(streamNameCopy, event.Offset)
	}

	job.mu.Unlock()

	jp.offsetsCommitted.Add(1)
	if jp.config.PersistenceMode_ == persistenceModeSync {
		jp.offsetDB.save(jp.jobs, jp.jobsMu)
	}
}

func (jp *jobProvider) processNotification(e notify.Event, filename string, stat os.FileInfo) {
	if filename == jp.config.OffsetsFile || filename == jp.config.OffsetsFileTmp {
		return
	}

	isWrite := e == notify.Write

	if stat.Mode()&os.ModeSymlink != 0 {
		inode := getInode(stat)
		jp.addSymlink(inode, filename)
		jp.refreshSymlink(filename, inode, isWrite)
		return
	}

	jp.refreshFile(stat, filename, "", isWrite)
}

func (jp *jobProvider) addSymlink(inode inodeID, filename string) {
	jp.symlinksMu.Lock()
	jp.symlinks[inode] = filename
	jp.symlinksMu.Unlock()
}

func (jp *jobProvider) refreshSymlink(symlink string, inode inodeID, isWrite bool) {
	if _, err := os.Lstat(symlink); err != nil {
		jp.logger.Warnf("symlink has been removed %s: %s", symlink, err.Error())

		jp.symlinksMu.Lock()
		delete(jp.symlinks, inode)
		jp.symlinksMu.Unlock()
		return
	}

	filename, err := os.Readlink(symlink)
	if err != nil {
		jp.logger.Warnf("symlink %s is broken: %s", symlink, err.Error())
		// for example, in the case of rotating the k8s pod logs symlink will be fixed soon
		return
	}

	filename, err = filepath.Abs(filename)
	if err != nil {
		jp.logger.Warnf("can't follow symlink to %s: %s", filename, err.Error())
		return
	}

	stat, err := os.Stat(filename)
	if err != nil {
		jp.logger.Warnf("can't follow symlink to %s: %s", filename, err.Error())
		return
	}

	jp.refreshFile(stat, filename, symlink, isWrite)
}

func (jp *jobProvider) refreshFile(stat os.FileInfo, filename string, symlink string, isWrite bool) {
	sourceID := sourceIDByStat(stat, symlink)
	jp.jobsMu.RLock()
	job, has := jp.jobs[sourceID]
	jp.jobsMu.RUnlock()

	if has {
		if isWrite {
			jp.checkFileWasTruncated(job, stat.Size())
		}
		job.mu.Lock()
		jp.tryResumeJobAndUnlock(job, filename)
		return
	}

	file, err := os.Open(filename)
	if err != nil {
		jp.logger.Warnf("file was already moved from creation place %s: %s", filename, err.Error())
		jp.errorOpenFileMetric.Inc()
		return
	}

	jp.addJob(file, stat, filename, symlink)
}

func (jp *jobProvider) checkFileWasTruncated(job *Job, size int64) {
	if job.isCompressed {
		return
	}

	job.mu.Lock()
	job.seek(0, io.SeekCurrent, "check file truncation")
	truncated := job.curOffset > size
	job.mu.Unlock()

	if truncated {
		jp.truncateJob(job)
	}
}

func isCompressed(mimeType string) bool {
	switch mimeType {
	case mimeTypeGzip, mimeTypeZstd, mimeTypeLz4:
		return true
	default:
		return false
	}
}

func (jp *jobProvider) addJob(file *os.File, stat os.FileInfo, filename string, symlink string) {
	sourceID := sourceIDByStat(stat, symlink)

	jp.jobsMu.Lock()
	defer jp.jobsMu.Unlock()
	// check again in case when the file was created, removed (or renamed) and created again.
	_, has := jp.jobs[sourceID]
	if has {
		jp.logger.Warnf("job for a file %q was already created", filename)
		if err := file.Close(); err != nil {
			jp.logger.Errorf("can't close file %s %v in case of already created file", filename, err)
		}
		return
	}

	inode := getInode(stat)
	mimeType := getMimeType(filename)

	job := &Job{
		file:         file,
		isCompressed: isCompressed(mimeType),
		mimeType:     mimeType,
		inode:        inode,
		filename:     filename,
		symlink:      symlink,
		sourceID:     sourceID,

		isVirgin:   true,
		isDone:     true,
		shouldSkip: atomic.Bool{},

		offsets: nil,

		mu: &sync.Mutex{},
	}

	jp.initEofInfo(job)

	// set curOffset
	job.seek(0, io.SeekCurrent, "add job")

	// load saved offsets only on start phase
	if jp.isStarted.Load() {
		jp.initJobOffset(offsetsOpReset, job)
	} else {
		jp.initJobOffset(jp.config.OffsetsOp_, job)
	}
	jp.jobs[sourceID] = job

	jobsLen := len(jp.jobs)
	jp.numberOfCurrentJobsMetric.Set(float64(jobsLen))

	if jobsLen > jp.config.MaxFiles {
		jp.logger.Fatalf(
			"limit max_files=%d is reached for input plugin, consider increase this parameter",
			jp.config.MaxFiles,
		)
	}
	jp.jobsLog = append(jp.jobsLog, filename)
	jp.jobsDone.Add(1)

	if symlink != "" {
		jp.logger.Infof("job added for a file %d:%s, symlink=%s", sourceID, filename, symlink)
	} else {
		jp.logger.Infof("job added for a file %d:%s", sourceID, filename)
	}

	job.mu.Lock()
	jp.tryResumeJobAndUnlock(job, filename)
}

func sourceIDByStat(s os.FileInfo, symlink string) pipeline.SourceID {
	inode := int64(s.Sys().(*syscall.Stat_t).Ino)

	symHash := inode * 8922886018542929
	for _, c := range symlink {
		symHash <<= 2
		symHash -= 1
		symHash += int64(c) * 8460724049
	}

	// since the inode number is more likely only 32 bit, use upper bits to store hash symlink
	return pipeline.SourceID(inode + symHash&math.MaxUint32)
}

func (jp *jobProvider) initJobOffset(operation offsetsOp, job *Job) {
	switch operation {
	case offsetsOpTail:
		job.seek(0, io.SeekEnd, "job initialization")

		if job.curOffset == 0 {
			return
		}

		// current offset may be in the middle of an event, so worker skips data to the next line
		// by applying this offset it'll guarantee that full log won't be skipped
		magicOffset := int64(-1)
		job.seek(magicOffset, io.SeekEnd, "job initialization")
		job.shouldSkip.Store(true)

	case offsetsOpReset:
		job.seek(0, io.SeekStart, "job initialization")
	case offsetsOpContinue:
		offsets, has := jp.loadedOffsets[job.sourceID]
		if has && len(offsets.streams) == 0 {
			jp.logger.Panicf("can't instantiate job, no streams in source %d:%q", job.sourceID, job.filename)
		}
		if !has {
			job.seek(0, io.SeekStart, "job initialization")
			return
		}

		job.offsets = pipeline.SliceFromMap(offsets.streams)
		// find min Offset to start read from it
		minOffset := int64(math.MaxInt64)
		for _, offset := range offsets.streams {
			if offset < minOffset {
				minOffset = offset
			}
		}
		job.seek(minOffset, io.SeekStart, "job initialization")
	default:
		jp.logger.Panicf("unknown offsets op: %d", jp.config.OffsetsOp_)
	}
}

func (jp *jobProvider) initEofInfo(job *Job) {
	offsets, has := jp.loadedOffsets[job.sourceID]
	if !has {
		return
	}

	job.eofReadInfo.setUnixNanoTimestamp(offsets.lastReadTimestamp)

	minOffset := int64(math.MaxInt64)
	for _, offset := range offsets.streams {
		if offset < minOffset {
			minOffset = offset
		}
	}
	job.eofReadInfo.setOffset(minOffset)
}

// tryResumeJob job should be already locked and it'll be unlocked.
func (jp *jobProvider) tryResumeJobAndUnlock(job *Job, filename string) {
	jp.logger.Debugf("job for %d:%s resumed", job.sourceID, job.filename)

	if !job.isDone {
		job.mu.Unlock()
		return
	}

	job.filename = filename
	job.isDone = false

	if jp.jobsDone.Add(-1) < 0 {
		jp.logger.Panicf("done jobs counter is less than zero")
	}

	job.mu.Unlock()
	jp.jobsChan <- job
}

func (jp *jobProvider) doneJob(job *Job) {
	job.mu.Lock()
	if job.isDone {
		jp.logger.Panicf("job is already done")
	}
	job.isDone = true
	job.isVirgin = false

	jp.jobsMu.Lock()
	v := int(jp.jobsDone.Add(1))

	jobsLen := len(jp.jobs)
	jp.numberOfCurrentJobsMetric.Set(float64(jobsLen))

	if v > jobsLen {
		jp.logger.Panicf("done jobs counter is more than job count")
	}
	jp.jobsMu.Unlock()

	job.mu.Unlock()
}

func (jp *jobProvider) truncateJob(job *Job) {
	job.mu.Lock()
	defer job.mu.Unlock()

	job.ignoreEventsLE = job.lastEventSeq

	if job.isCompressed {
		job.compressedOffset = 0
		job.memberBytesRead = 0
		job.curOffset = 0
	} else {
		job.seek(0, io.SeekStart, "truncation")
	}

	for _, strOff := range job.offsets {
		job.offsets.Set(strOff.Stream, 0)
	}

	jp.logger.Infof("job %d:%s was truncated, reading will start over, events with id less than %d will be ignored", job.sourceID, job.filename, job.ignoreEventsLE)
}

func (jp *jobProvider) saveOffsetsCyclic(duration time.Duration) {
	lastCommitted := int64(0)
	for {
		select {
		case <-jp.stopSaveOffsetsCh:
			return
		default:
			offsetsCommitted := jp.offsetsCommitted.Load()
			if lastCommitted != offsetsCommitted {
				lastCommitted = offsetsCommitted
				jp.offsetDB.save(jp.jobs, jp.jobsMu)
			}
			time.Sleep(duration)
		}
	}
}

func (jp *jobProvider) canMove(job *Job) bool {
	if jp.config.MoveToDir == "" || job.symlink != "" {
		return false
	}
	if jp.config.MoveFilenamePattern == "" {
		return true
	}

	match, err := doublestar.PathMatch(jp.config.MoveFilenamePattern, filepath.Base(job.filename))
	if err != nil {
		jp.logger.Errorf("wrong move_filename_pattern %s: %s", jp.config.MoveFilenamePattern, err)
	}
	return match
}

func (jp *jobProvider) prepareMoveDestination(filename string) (string, error) {
	rel, err := filepath.Rel(jp.watcher.commonPath, filename)
	if err != nil {
		return "", err
	}

	dir := jp.config.MoveToDir
	if strings.Contains(dir, "%") {
		now := xtime.GetInaccurateTime()
		dir = strings.ReplaceAll(dir, "%y", now.Format("2006"))
		dir = strings.ReplaceAll(dir, "%m", now.Format("01"))
		dir = strings.ReplaceAll(dir, "%d", now.Format("02"))
	}

	dst := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(dst), os.ModePerm); err != nil {
		return "", err
	}

	return dst, nil
}

func (jp *jobProvider) reportStats() {
	time.Sleep(jp.config.ReportInterval_)
	lastSaves := jp.offsetDB.savesTotal.Load()
	for {
		select {
		case <-jp.stopReportCh:
			return
		default:
			jp.jobsMu.Lock()
			l := len(jp.jobs)
			jp.jobsLog = jp.jobsLog[:0]
			jp.jobsMu.Unlock()

			savesTotal := jp.offsetDB.savesTotal.Load() - lastSaves
			lastSaves = savesTotal
			jp.logger.Infof("file plugin stats for last %d seconds: offsets saves=%d, jobs done=%d, jobs total=%d", jp.config.ReportInterval_/time.Second, savesTotal, jp.jobsDone.Load(), l)

			time.Sleep(jp.config.ReportInterval_)
		}
	}
}

/*{ maintenance
For now maintenance consists of two stages:
* Symlinks
* Jobs

Symlinks maintenance detects if underlying file of symlink is changed.
Job maintenance `fstat` tracked files to detect if new portion of data have been written to the file. If job is in `done` state when it releases and reopens file descriptor to allow third party software delete the file.
}*/

func (jp *jobProvider) maintenance() {
	time.Sleep(jp.config.MaintenanceInterval_)
	for {
		select {
		case <-jp.stopMaintenanceCh:
			return
		default:
			jp.maintenanceJobs()
			jp.maintenanceSymlinks()

			time.Sleep(jp.config.MaintenanceInterval_)
		}
	}
}

func (jp *jobProvider) maintenanceSymlinks() {
	jp.symlinksMu.Lock()
	symlinks := make([]symlinkInfo, 0, len(jp.symlinks))
	for inode, filename := range jp.symlinks {
		symlinks = append(symlinks, symlinkInfo{
			filename: filename,
			inode:    inode,
		})
	}
	jp.symlinksMu.Unlock()

	for _, info := range symlinks {
		jp.refreshSymlink(info.filename, info.inode, false)
	}
}

func (jp *jobProvider) maintenanceJobs() {
	// snapshot jobs to avoid long lock
	jp.jobsMu.RLock()
	jobs := make([]*Job, 0, len(jp.jobs))
	for _, job := range jp.jobs {
		jobs = append(jobs, job)
	}
	jp.jobsMu.RUnlock()

	resumed := 0
	reopened := 0
	notDone := 0
	deleted := 0
	moved := 0
	errs := 0
	for _, job := range jobs {
		result := jp.maintenanceJob(job)
		switch result {
		case maintenanceResultResumed:
			resumed++
		case maintenanceResultNoop:
			reopened++
		case maintenanceResultNotDone:
			notDone++
		case maintenanceResultDeleted:
			deleted++
		case maintenanceResultMoved:
			moved++
		case maintenanceResultError:
			errs++
		}
	}

	jp.logger.Infof("file plugin maintenance stats: not done=%d, resumed=%d, reopened=%d, deleted=%d, moved=%d, errors=%d", notDone, resumed, reopened, deleted, moved, errs)
}

func (jp *jobProvider) maintenanceJob(job *Job) int {
	// can't use defer here because of jp.deleteJobAndUnlock()
	job.mu.Lock()

	isDone := job.isDone
	filename := job.filename
	file := job.file
	inode := job.inode

	if !isDone {
		job.mu.Unlock()
		return maintenanceResultNotDone
	}

	stat, err := file.Stat()
	if err != nil {
		job.mu.Unlock()
		jp.logger.Warnf("can't stat file %s", filename)

		return maintenanceResultError
	}

	job.seek(0, io.SeekCurrent, "maintenance")

	expectedSize := job.curOffset
	if job.isCompressed {
		expectedSize = job.eofReadInfo.getSize()
	}
	if stat.Size() != expectedSize {
		jp.tryResumeJobAndUnlock(job, filename)
		return maintenanceResultResumed
	}

	// filename was changed
	if filepath.Base(job.filename) != stat.Name() {
		job.filename = filepath.Join(filepath.Dir(job.filename), stat.Name())
		job.mu.Unlock()

		return maintenanceResultNoop
	}

	// try release file descriptor in the case file have been deleted
	// for that reason just close it and immediately try to open
	err = file.Close()
	if err != nil {
		jp.logger.Fatalf("can't close a file %s: %s", filename, err.Error())
		panic("")
	}

	file, err = os.Open(filename)
	if err != nil {
		// the file could be renamed, look it up by inode
		if newPath, found := findPathByInode(filepath.Dir(filename), inode); found {
			job.filename = newPath
			filename = newPath
			file, err = os.Open(newPath)
		}
	}
	if err != nil {
		jp.deleteJobAndUnlock(job)
		jp.logger.Infof("job for a file %d:%s have been released", inode, filename)

		return maintenanceResultDeleted
	}

	stat, err = file.Stat()
	if err != nil {
		jp.logger.Panicf("can't stat a file %s: %s", filename, err.Error())
	}

	// it isn't a file that was in the job, don't process it
	newInode := getInode(stat)
	if newInode != inode {
		jp.deleteJobAndUnlock(job)
		if err = file.Close(); err != nil {
			jp.logger.Errorf("can't close file %s %v in case of different inodes", filename, err)
		}
		return maintenanceResultDeleted
	}

	if job.isCompressed && stat.Size() != job.eofReadInfo.getSize() {
		job.file = file
		jp.tryResumeJobAndUnlock(job, filename)
		return maintenanceResultResumed
	}

	if jp.canMove(job) {
		job.file = file

		moveErr := func(format string, args ...any) int {
			jp.logger.Errorf(format, args...)
			job.seek(job.curOffset, io.SeekStart, "maintenance")
			job.mu.Unlock()
			return maintenanceResultError
		}

		dst, err := jp.prepareMoveDestination(filename)
		if err != nil {
			return moveErr("can't prepare move destination for %s: %s", filename, err)
		}

		if _, err := os.Stat(dst); err == nil {
			return moveErr("can't move file %s: destination %s already exists", filename, dst)
		}

		err = os.Rename(filename, dst)
		if errors.Is(err, syscall.EXDEV) {
			var out *os.File
			out, err = os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
			if err == nil {
				_, err = io.Copy(out, file)
				if err == nil {
					// Restore the original permissions
					err = out.Chmod(stat.Mode().Perm())
				}

				err = errors.Join(err, out.Close())
				if err != nil {
					err = errors.Join(err, os.Remove(dst))
				} else {
					err = os.Remove(filename)
				}
			}
		}

		if err != nil {
			return moveErr("can't move file %s to %s: %s", filename, dst, err)
		}

		if err := file.Close(); err != nil {
			jp.logger.Errorf("can't close file %s after moving: %s", filename, err)
		}
		jp.logger.Infof("file %s moved to %s", filename, dst)
		jp.deleteJobAndUnlock(job)
		return maintenanceResultMoved
	}

	if jp.config.RemoveAfter_ > 0 && xtime.GetInaccurateTime().Sub(job.eofReadInfo.getTimestamp()) > jp.config.RemoveAfter_ {
		err = file.Close()
		if err != nil {
			jp.logger.Errorf("cannot close file %s: ", err)
		}
		jp.deleteJobAndUnlock(job)
		err = os.Remove(file.Name())
		if err != nil {
			jp.logger.Errorf("cannot remove file %s: ", err)
		}
		return maintenanceResultDeleted
	}

	// seek to saved offset
	job.file = file
	job.seek(job.curOffset, io.SeekStart, "maintenance")

	job.mu.Unlock()

	return maintenanceResultNoop
}

// deleteJob job should be already locked and it'll be unlocked
func (jp *jobProvider) deleteJobAndUnlock(job *Job) {
	if !job.isDone {
		jp.logger.Panicf("can't delete job, it isn't done: %d:%s", job.sourceID, job.filename)
	}
	sourceID := job.sourceID
	filename := job.filename
	job.mu.Unlock()

	jp.jobsMu.Lock()
	delete(jp.jobs, sourceID)
	c := jp.jobsDone.Add(-1)
	jp.jobsMu.Unlock()

	jp.logger.Infof("job %d:%s deleted", job.sourceID, filename)
	if c < 0 {
		jp.logger.Panicf("done jobs counter less than zero")
	}
}

func getInode(stat os.FileInfo) inodeID {
	return inodeID(stat.Sys().(*syscall.Stat_t).Ino)
}

func findPathByInode(dir string, inode inodeID) (string, bool) {
	matches, err := os.ReadDir(dir)
	if err != nil {
		return "", false
	}

	for _, match := range matches {
		if match.IsDir() {
			continue
		}
		info, err := match.Info()
		if err != nil {
			continue
		}
		if getInode(info) == inode {
			return filepath.Join(dir, match.Name()), true
		}
	}

	return "", false
}
