package throttle

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ozontech/file.d/pipeline"
)

const EPS = 1e-9

type inMemoryLimiter struct {
	limit   complexLimit
	buckets buckets
	mu      sync.Mutex

	// nowFn is passed to create limiters and required for test purposes
	nowFn func() time.Time

	// metrics
	metricLabelsBuf   []string
	limitDistrMetrics *limitDistributionMetrics

	criticalErrorHandler pipeline.CriticalErrorHandler
}

// newInMemoryLimiter returns limiter instance.
func newInMemoryLimiter(
	cfg *limiterConfig,
	limit *complexLimit,
	limitDistrMetrics *limitDistributionMetrics,
	nowFn func() time.Time,
) *inMemoryLimiter {
	distSize := limit.distributions.size()

	l := &inMemoryLimiter{
		limit: complexLimit{
			value: limit.value,
			kind:  limit.kind,
		},
		buckets: newBuckets(
			cfg.bucketsCount,
			distSize+1, // +1 because of default distribution
			cfg.bucketInterval,
		),

		nowFn: nowFn,

		metricLabelsBuf:   make([]string, 0, len(limitDistrMetrics.CustomLabels)+1),
		limitDistrMetrics: limitDistrMetrics,

		criticalErrorHandler: cfg.criticalErrorHandler,
	}
	if l.criticalErrorHandler == nil {
		l.criticalErrorHandler = pipeline.NoopCriticalErrorHandler
	}

	// need a copy due to possible runtime changes (sync with redis)
	if distSize > 0 {
		l.limit.distributions = limit.distributions.copy()
	}

	return l
}

func (l *inMemoryLimiter) sync() {}

func (l *inMemoryLimiter) isAllowed(event *pipeline.Event, ts time.Time) bool {
	limit := l.getLimit()

	// limit value fast check without races
	if limit < 0 {
		return true
	}

	l.lock()
	defer l.unlock()

	id := l.rebuildBuckets(ts)
	index := id - l.buckets.getMinID()

	// If the limit is given with distribution, then distributed buckets are used
	distrIdx := 0
	distrFieldVal := ""
	if l.limit.distributions.isEnabled() {
		distrFieldVal, distrIdx, limit = l.getDistrData(index, event)
	}

	switch l.limit.kind {
	case "", limitKindCount:
		l.buckets.add(index, distrIdx, 1)
	case limitKindSize:
		l.buckets.add(index, distrIdx, int64(event.Size))
	default:
		l.criticalErrorHandler.OnCriticalError(fmt.Errorf("unknown type of the inMemoryLimiter: %q", l.limit.kind))
		return false
	}

	isAllowed := l.buckets.get(index, distrIdx) <= limit

	if !isAllowed && l.limit.distributions.isEnabled() {
		l.updateDistrMetrics(distrFieldVal, event)
	}

	return isAllowed
}

// getDistrData returns distribution field value, index and limit
func (l *inMemoryLimiter) getDistrData(bucketIdx int, event *pipeline.Event) (string, int, int64) {
	fieldVal := event.Root.Dig(l.limit.distributions.field...).AsString()
	idx, limit := l.limit.distributions.getLimit(fieldVal)

	// The distribution index in the bucket matches the distribution value index in distributions,
	// but is shifted by 1 because default distribution has index 0.
	idx++

	if idx > 0 {
		return fieldVal, idx, limit
	}

	// For default distribution check in advance that we are within the limit.
	// If not, then try to steal reserve from the most free distribution.
	val := int64(1)
	if l.limit.kind == limitKindSize {
		val = int64(event.Size)
	}

	// Within the limit
	if l.buckets.get(bucketIdx, idx)+val <= limit {
		return fieldVal, idx, limit
	}

	// Looking for a distribution with the most free space.
	// If found, updating idx and limit - use different bucket for check allowance.
	maxDiff := int64(-1)
	for i, d := range l.limit.distributions.distributions {
		curVal := l.buckets.get(bucketIdx, i+1)
		if curDiff := d.limit - (curVal + val); curDiff > maxDiff {
			maxDiff = curDiff
			idx = i + 1
			limit = d.limit
		}
	}

	return fieldVal, idx, limit
}

func (l *inMemoryLimiter) updateDistrMetrics(fieldVal string, event *pipeline.Event) {
	l.metricLabelsBuf = l.metricLabelsBuf[:0]

	l.metricLabelsBuf = append(l.metricLabelsBuf, fieldVal)
	for _, lbl := range l.limitDistrMetrics.CustomLabels {
		val := "not_set"
		node := event.Root.Dig(lbl)
		if node != nil {
			val = node.AsString()
		}
		l.metricLabelsBuf = append(l.metricLabelsBuf, val)
	}

	switch l.limit.kind {
	case "", limitKindCount:
		l.limitDistrMetrics.EventsCount.WithLabelValues(l.metricLabelsBuf...).Inc()
	case limitKindSize:
		l.limitDistrMetrics.EventsSize.WithLabelValues(l.metricLabelsBuf...).Add(float64(event.Size))
	}
}

func (l *inMemoryLimiter) lock() {
	l.mu.Lock()
}

func (l *inMemoryLimiter) unlock() {
	l.mu.Unlock()
}

func (l *inMemoryLimiter) updateLimit(limit int64) {
	atomic.StoreInt64(&l.limit.value, limit)
}

func (l *inMemoryLimiter) updateDistribution(distribution limitDistributionCfg) error {
	if distribution.isEmpty() && l.limit.distributions.size() == 0 {
		return nil
	}
	ld, err := parseLimitDistribution(distribution, l.getLimit())
	if err != nil {
		return err
	}

	l.lock()
	defer l.unlock()

	// recreate buckets
	if l.limit.distributions.size() != ld.size() {
		l.buckets = newBuckets(
			l.buckets.getCount(),
			ld.size()+1, // +1 because of default distribution
			l.buckets.getInterval(),
		)
	}

	l.limit.distributions = ld
	return nil
}

func (l *inMemoryLimiter) getBucket(bucketIdx int, buf []int64) []int64 {
	return l.buckets.getAll(bucketIdx, buf)
}

// Not thread safe - use lock&unlock methods!
func (l *inMemoryLimiter) updateBucket(bucketIdx, distrIdx int, value int64) {
	l.buckets.set(bucketIdx, distrIdx, value)
}

// Not thread safe - use lock&unlock methods!
func (l *inMemoryLimiter) resetBucket(bucketIdx int) {
	l.buckets.reset(bucketIdx)
}

func (l *inMemoryLimiter) isBucketEmpty(bucketIdx int) bool {
	return l.buckets.isEmpty(bucketIdx)
}

// rebuildBuckets will rebuild buckets for given ts and returns actual bucket id
// Not thread safe - use lock&unlock methods!
func (l *inMemoryLimiter) rebuildBuckets(ts time.Time) int {
	return l.buckets.rebuild(l.nowFn(), ts)
}

// actualizeBucketIdx checks probable shift of buckets and returns actual bucket index and actuality
func (l *inMemoryLimiter) actualizeBucketIdx(maxID, bucketIdx int) (int, bool) {
	return l.buckets.actualizeIndex(maxID, bucketIdx)
}

func (l *inMemoryLimiter) bucketsCount() int {
	return l.buckets.getCount()
}

func (l *inMemoryLimiter) bucketsInterval() time.Duration {
	return l.buckets.getInterval()
}

func (l *inMemoryLimiter) bucketsMinID() int {
	return l.buckets.getMinID()
}

func (l *inMemoryLimiter) getLimitCfg() limitCfg {
	return limitCfg{}
}

func (l *inMemoryLimiter) getLimit() int64 {
	return atomic.LoadInt64(&l.limit.value)
}

func (l *inMemoryLimiter) isLimitCfgChanged(curLimit int64, curDistribution []limitDistributionRatio) bool {
	if l.getLimit() != curLimit {
		return true
	}

	curDistributionsCount := 0

	l.lock()
	defer l.unlock()
	for _, ldRatio := range curDistribution {
		curDistributionsCount += len(ldRatio.Values)
		for _, fieldValue := range ldRatio.Values {
			idx, has := l.limit.distributions.idxByKey[fieldValue]
			if !has || math.Abs(l.limit.distributions.distributions[idx].ratio-ldRatio.Ratio) > EPS {
				return true
			}
		}
	}
	distributionsCount := len(l.limit.distributions.idxByKey)

	return distributionsCount != curDistributionsCount
}

func (l *inMemoryLimiter) setNowFn(fn func() time.Time) {
	l.lock()
	l.nowFn = fn
	l.unlock()
}
