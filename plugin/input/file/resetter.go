package file

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"

	"github.com/ozontech/file.d/logger"
	"github.com/ozontech/file.d/pipeline"
	"gopkg.in/yaml.v3"
)

// ResetterRegistryInstance is an instance of the registry.
var ResetterRegistryInstance = &ResetterRegistry{
	pipelineToResetter: make(map[string]*resetter),
}

// ResetterRegistry is a registry that holds map of pipeline names to file plugins and functions to reset their offsets.
type ResetterRegistry struct {
	pipelineToResetter map[string]*resetter
}

// AddResetter adds plugin to the ResetterRegistry.
func (rr *ResetterRegistry) AddResetter(pipelineName string, plug *Plugin) {
	rr.pipelineToResetter[pipelineName] = &resetter{
		plug:     plug,
		offsetMu: sync.Mutex{},
	}
}

// Reset truncates jobs if the plugin has started or delete the whole offset file
// or just one entry if inode or source_id was setted in a request.
func (rr *ResetterRegistry) Reset(w http.ResponseWriter, request *http.Request) {
	pipe := strings.Split(request.URL.Path, "/")[2]

	resetter, ok := rr.pipelineToResetter[pipe]
	if !ok {
		logger.Errorf("pipeline '%s' is not registered", pipe)
		http.Error(w, "pipeline is not registered", http.StatusNotFound)
		return
	}

	resetter.reset(request)
}

// resetter is a global struct for /reset endpoint of the plugin.
// It truncates jobs and tries to fix the offset file if the plugin can't load it.
type resetter struct {
	plug     *Plugin
	offsetMu sync.Mutex
}

func (r *resetter) reset(request *http.Request) {
	type Req struct {
		INode    uint64 `json:"inode,omitempty"`
		SourceID uint64 `json:"source_id,omitempty"`
	}
	var req Req
	dec := json.NewDecoder(request.Body)
	if err := dec.Decode(&req); err != nil {
		r.criticalError(fmt.Errorf("can't decode req body: %+v", request.Body))
		return
	}

	if r.plug == nil {
		logger.Errorf("can't reset because plug has not been set")
		return
	}

	if r.plug.jobProvider == nil {
		r.criticalError(fmt.Errorf("can't reset because file input plugin has not been started yet"))
		return
	}

	jp := r.plug.jobProvider

	truncateAll := req.INode == 0 && req.SourceID == 0

	if jp.isStarted.Load() {
		r.truncateJobs(truncateAll, req.INode, req.SourceID)

		return
	}

	r.offsetMu.Lock()
	defer r.offsetMu.Unlock()

	switch {
	case truncateAll:
		deleteOffsetFile(jp.offsetDB.curOffsetsFile, r.plug.criticalErrorHandler)
	case req.INode > 0:
		deleteOneOffsetByField(jp.offsetDB, "inode", req.INode, r.plug.criticalErrorHandler)
	case req.SourceID > 0:
		deleteOneOffsetByField(jp.offsetDB, "source_id", req.SourceID, r.plug.criticalErrorHandler)
	}

	offsets, err := jp.offsetDB.load()
	if err != nil {
		r.criticalError(fmt.Errorf("can't load offsets: %s", err.Error()))
		return
	}
	jp.loadedOffsets = offsets
}

func (r *resetter) criticalError(err error) {
	if r.plug == nil || r.plug.criticalErrorHandler == nil {
		logger.Errorf("critical error during reset: %s", err)
		return
	}
	r.plug.criticalErrorHandler.OnCriticalError(err)
}

func (r *resetter) truncateJobs(truncateAll bool, inode, sourceID uint64) {
	jp := r.plug.jobProvider

	jp.jobsMu.Lock()
	defer jp.jobsMu.Unlock()

	for _, j := range jp.jobs {
		if truncateAll || uint64(j.inode) == inode || uint64(j.sourceID) == sourceID {
			jp.truncateJob(j)
		}
	}
}

func deleteOffsetFile(f string, handler pipeline.CriticalErrorHandler) {
	if err := os.Remove(f); err != nil {
		if handler != nil {
			handler.OnCriticalError(fmt.Errorf("can't remove file: %s", err))
		}
	}
}

// deleteOneOffsetByField tries to parse the offset file and delete one entry by inode or source_id.
func deleteOneOffsetByField(o *offsetDB, fieldName string, fieldVal uint64, handler pipeline.CriticalErrorHandler) {
	o.mu.Lock()
	defer o.mu.Unlock()

	f, err := os.ReadFile(o.curOffsetsFile)
	if err != nil {
		handler.OnCriticalError(fmt.Errorf("can't read file, try to reset all file. Error: %s", err.Error()))
		return
	}

	files := make([]map[string]any, 0)
	err = yaml.Unmarshal(f, &files)
	if err != nil {
		handler.OnCriticalError(fmt.Errorf("can't unmarshal file, try to reset all file. err: %s file:\n%s", err.Error(), f))
		return
	}

	for i := range files {
		field, ok := files[i][fieldName].(int)
		if !ok || field == 0 || uint64(field) != fieldVal {
			continue
		}

		last := len(files) - 1
		files[i] = files[last]
		files[last] = nil
		files = files[:last]

		out, err := yaml.Marshal(files)
		if err != nil {
			handler.OnCriticalError(fmt.Errorf("can't marshal file back, try to reset all file"))
			return
		}

		err = os.WriteFile(o.curOffsetsFile, out, 0)
		if err != nil {
			handler.OnCriticalError(fmt.Errorf("can't write file back, try to reset all file"))
			return
		}

		return
	}
}
