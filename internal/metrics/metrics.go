// Package metrics holds the server's Prometheus registry and HTTP metrics.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics owns a private registry so the server never touches the global one.
type Metrics struct {
	reg      *prometheus.Registry
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec

	writeWait         prometheus.Histogram
	writeWaitTimeouts prometheus.Counter
	concurrency       *prometheus.CounterVec
	quota             *prometheus.CounterVec
	auth              *prometheus.CounterVec

	backupSyncs        prometheus.Counter
	backupSyncFailures prometheus.Counter
	backupSyncDuration prometheus.Histogram

	snapshotFailures prometheus.Counter
	writesRefused    prometheus.Counter
	coldStartTime    prometheus.Histogram
}

// Label values of the component metrics. Each series is exported from the
// start, at zero, and no other value is used.
var (
	concurrencyScopes  = []string{"database", "tenant"}
	quotaKinds         = []string{"read", "write"}
	authFailureReasons = []string{"invalid", "expired", "revoked", "forbidden"}
)

func New() *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sqlite_server_http_requests_total",
			Help: "HTTP requests by class and status code.",
		}, []string{"class", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "sqlite_server_http_request_duration_seconds",
			Help:    "HTTP request duration by class.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60},
		}, []string{"class"}),
		writeWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "sqlite_server_write_wait_seconds",
			Help:    "Time statements waited for a database's write queue.",
			Buckets: []float64{.001, .005, .01, .05, .1, .5, 1, 2.5, 5, 10},
		}),
		writeWaitTimeouts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sqlite_server_write_wait_timeouts_total",
			Help: "Waits for a database's write queue that hit the busy timeout.",
		}),
		concurrency: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sqlite_server_concurrency_rejections_total",
			Help: "Client requests rejected by the per-database or per-tenant concurrency limit.",
		}, []string{"scope"}),
		quota: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sqlite_server_quota_rejections_total",
			Help: "Statements rejected by the rows read or rows written quota.",
		}, []string{"kind"}),
		auth: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sqlite_server_auth_failures_total",
			Help: "Client requests rejected for their token, by reason.",
		}, []string{"reason"}),
		backupSyncs: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sqlite_server_backup_syncs_total",
			Help: "Backup syncs, including final syncs.",
		}),
		backupSyncFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sqlite_server_backup_sync_failures_total",
			Help: "Backup syncs that failed.",
		}),
		backupSyncDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "sqlite_server_backup_sync_duration_seconds",
			Help:    "Backup sync duration.",
			Buckets: []float64{.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
		}),
		snapshotFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sqlite_server_backup_snapshot_failures_total",
			Help: "Periodic level-9 snapshot uploads that failed.",
		}),
		writesRefused: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sqlite_server_writes_refused_backup_total",
			Help: "Statements refused with BACKUP_UNAVAILABLE because the backup lagged beyond --max-unsynced.",
		}),
		coldStartTime: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "sqlite_server_cold_start_duration_seconds",
			Help:    "Time from the start of a successful cold start's restore to the database being marked active.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30},
		}),
	}
	for _, v := range concurrencyScopes {
		m.concurrency.WithLabelValues(v)
	}
	for _, v := range quotaKinds {
		m.quota.WithLabelValues(v)
	}
	for _, v := range authFailureReasons {
		m.auth.WithLabelValues(v)
	}
	m.reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.requests,
		m.duration,
		m.writeWait,
		m.writeWaitTimeouts,
		m.concurrency,
		m.quota,
		m.auth,
	)
	return m
}

// RegisterBackups registers the backup families; call it only when backups
// are enabled. ObserveBackupSync may be called before it.
func (m *Metrics) RegisterBackups() {
	m.reg.MustRegister(m.backupSyncs, m.backupSyncFailures, m.backupSyncDuration,
		m.snapshotFailures, m.writesRefused, m.coldStartTime)
}

// Registry returns the registry for other packages to register collectors on.
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// ObserveRequest records one finished request.
func (m *Metrics) ObserveRequest(class string, code int, d time.Duration) {
	m.requests.WithLabelValues(class, strconv.Itoa(code)).Inc()
	m.duration.WithLabelValues(class).Observe(d.Seconds())
}

// CounterFunc registers a counter whose value is read from f at each scrape.
func (m *Metrics) CounterFunc(name, help string, f func() float64) {
	m.reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, f))
}

// GaugeFunc registers a gauge whose value is read from f at each scrape.
func (m *Metrics) GaugeFunc(name, help string, f func() float64) {
	m.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, f))
}

// ObserveWriteWait records one wait for a database's write queue.
func (m *Metrics) ObserveWriteWait(d time.Duration, timedOut bool) {
	m.writeWait.Observe(d.Seconds())
	if timedOut {
		m.writeWaitTimeouts.Inc()
	}
}

// RejectConcurrency counts a request rejected by the limit of scope:
// "database" or "tenant".
func (m *Metrics) RejectConcurrency(scope string) { m.concurrency.WithLabelValues(scope).Inc() }

// RejectQuota counts a statement rejected by the quota of kind: "read" or
// "write".
func (m *Metrics) RejectQuota(kind string) { m.quota.WithLabelValues(kind).Inc() }

// AuthFailure counts a request rejected for reason: "invalid", "expired",
// "revoked" or "forbidden".
func (m *Metrics) AuthFailure(reason string) { m.auth.WithLabelValues(reason).Inc() }

// ObserveBackupSync records one backup sync.
func (m *Metrics) ObserveBackupSync(d time.Duration, err error) {
	m.backupSyncs.Inc()
	if err != nil {
		m.backupSyncFailures.Inc()
	}
	m.backupSyncDuration.Observe(d.Seconds())
}

// ObserveSnapshotFailure counts a failed periodic snapshot upload.
func (m *Metrics) ObserveSnapshotFailure() { m.snapshotFailures.Inc() }

// RefuseBackupWrite counts a statement refused for the backup lag.
func (m *Metrics) RefuseBackupWrite() { m.writesRefused.Inc() }

// ObserveColdStart records the duration of a successful cold start.
func (m *Metrics) ObserveColdStart(d time.Duration) { m.coldStartTime.Observe(d.Seconds()) }
