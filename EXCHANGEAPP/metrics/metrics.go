package metrics

import (
	"exchangeapp/config"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// ==================== 1. API RED 指标 ====================
	// 注意防高基数：route 必须使用 Gin 路由模板 ctx.FullPath()（如 /api/articles/:id），
	// 严禁把原始 URL Path、user_id、article_id 放进 label，否则会打爆 Prometheus 内存。

	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "Total number of HTTP requests handled by feed-api.",
	}, []string{"method", "route", "status"})

	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request latency histogram in seconds (for cross-pod P50/P95/P99).",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
	}, []string{"method", "route"})

	HTTPRequestsInFlight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "http_requests_in_flight",
		Help: "Current number of in-flight HTTP requests.",
	})

	// ==================== 2. Feed 读路径分层命中指标 ====================

	FeedReadSourceTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "feed_read_source_total",
		Help: "Feed read path hits by layer: timeline, outbox_l1, outbox_redis, pull_fresh, pull_stale, pull_db.",
	}, []string{"source"})

	FeedReturningRebuildTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "feed_returning_rebuild_total",
		Help: "Count of returning-user inbox materialization rebuilds after 7-day inactivity.",
	}, []string{"result"})

	// ==================== 3. ABC 推拉路由与过滤效率指标 ====================

	FeedFanoutRouteTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "feed_fanout_route_total",
		Help: "Total articles routed by deterministic ABC fanout strategy.",
	}, []string{"strategy", "shard"})

	FeedFanoutFollowersTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "feed_fanout_followers_total",
		Help: "Follower deliveries during fanout: pushed vs skipped_inactive (quantifies write savings).",
	}, []string{"result", "shard"})

	FeedFanoutDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "feed_fanout_duration_seconds",
		Help:    "Duration of fanout execution per article in seconds.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5},
	}, []string{"strategy", "shard"})

	FeedFanoutYieldTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "feed_fanout_yield_total",
		Help: "Number of graceful fanout time-slice yields for checkpoint resume.",
	}, []string{"shard"})

	FeedFanoutErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "feed_fanout_errors_total",
		Help: "Number of fanout errors grouped by strategy, shard, and reason.",
	}, []string{"strategy", "shard", "reason"})
)

// Handler 返回标准 Prometheus /metrics HTTP 处理器，挂载于内部管理端口 :9091。
func Handler() http.Handler {
	return promhttp.Handler()
}

// ShardLabel 返回当前进程的分片标签（低基数：0..N-1 或 all）。
func ShardLabel() string {
	if config.AppConfig != nil && config.AppConfig.IsFeedSharded() && config.AppConfig.Feed.ShardID >= 0 {
		return strconv.Itoa(config.AppConfig.Feed.ShardID)
	}
	return "all"
}

// GinMiddleware 采集所有业务接口的 RED 指标（Rate / Errors / Duration）。
func GinMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		// 跳过探针路径，避免 kubelet 探针流量稀释业务接口统计
		p := c.Request.URL.Path
		if p == "/healthz" || p == "/readyz" || p == "/metrics" {
			c.Next()
			return
		}

		HTTPRequestsInFlight.Inc()
		start := time.Now()
		defer func() {
			HTTPRequestsInFlight.Dec()
			route := c.FullPath()
			if route == "" {
				route = "unmatched"
			}
			status := strconv.Itoa(c.Writer.Status())
			HTTPRequestsTotal.WithLabelValues(c.Request.Method, route, status).Inc()
			HTTPRequestDuration.WithLabelValues(c.Request.Method, route).Observe(time.Since(start).Seconds())
		}()

		c.Next()
	}
}

// RecordFeedRead 记录 Feed 读路径各层命中次数（timeline / outbox_l1 / outbox_redis / pull_fresh / pull_stale / pull_db）。
func RecordFeedRead(source string, count int) {
	if count <= 0 {
		return
	}
	FeedReadSourceTotal.WithLabelValues(source).Add(float64(count))
}

// RecordReturningRebuild 记录回流用户重建结果（ok / err）。
func RecordReturningRebuild(ok bool) {
	res := "ok"
	if !ok {
		res = "err"
	}
	FeedReturningRebuildTotal.WithLabelValues(res).Inc()
}

// RecordFanoutRoute 记录 ABC 路由分发次数。
func RecordFanoutRoute(strategy string) {
	FeedFanoutRouteTotal.WithLabelValues(strategy, ShardLabel()).Inc()
}

// RecordFanoutFollowers 记录单次推送实际写入与活跃过滤跳过的粉丝数。
func RecordFanoutFollowers(pushed, skippedInactive int) {
	shard := ShardLabel()
	if pushed > 0 {
		FeedFanoutFollowersTotal.WithLabelValues("pushed", shard).Add(float64(pushed))
	}
	if skippedInactive > 0 {
		FeedFanoutFollowersTotal.WithLabelValues("skipped_inactive", shard).Add(float64(skippedInactive))
	}
}

// RecordFanoutDuration 记录单篇文章推送执行耗时。
func RecordFanoutDuration(strategy string, d time.Duration) {
	FeedFanoutDuration.WithLabelValues(strategy, ShardLabel()).Observe(d.Seconds())
}

// RecordFanoutYield 记录正常时间片让路次数（区别于真故障）。
func RecordFanoutYield() {
	FeedFanoutYieldTotal.WithLabelValues(ShardLabel()).Inc()
}

// RecordFanoutError 记录推送失败次数（reason: circuit_open / pool_congested / outbox_err / push_err）。
func RecordFanoutError(strategy, reason string) {
	FeedFanoutErrorsTotal.WithLabelValues(strategy, ShardLabel(), reason).Inc()
}

// ==================== 4. 业务状态桥接 Collector（按需在 Scrape 时采集）====================

// RuntimeStatsHooks 由 main.go 按当前进程角色注入对应服务的只读 Stats 回调。
type RuntimeStatsHooks struct {
	FanoutStats       func() map[string]any
	OutboxStats       func() map[string]any
	ActiveWindowStats func() map[string]any
}

type runtimeStatsCollector struct {
	hooks RuntimeStatsHooks

	outboxMu       sync.Mutex
	outboxCachedAt time.Time
	outboxCached   map[string]any

	poolPendingDesc   *prometheus.Desc
	retryDepthDesc    *prometheus.Desc
	breakersOpenDesc  *prometheus.Desc
	outboxCountDesc   *prometheus.Desc
	activeDirtyDesc   *prometheus.Desc
	activeCleanDesc   *prometheus.Desc
}

var registerStatsOnce sync.Once

// RegisterRuntimeStatsCollector 将现有服务的 Stats() 指标桥接到 Prometheus。
func RegisterRuntimeStatsCollector(hooks RuntimeStatsHooks) {
	registerStatsOnce.Do(func() {
		c := &runtimeStatsCollector{
			hooks: hooks,
			poolPendingDesc: prometheus.NewDesc(
				"feed_worker_pool_pending",
				"Current number of pending Tier-B async fanout tasks in worker pool.",
				[]string{"shard"}, nil,
			),
			retryDepthDesc: prometheus.NewDesc(
				"feed_retry_queue_depth",
				"Current depth of the per-shard Redis fanout retry ZSet.",
				[]string{"shard"}, nil,
			),
			breakersOpenDesc: prometheus.NewDesc(
				"feed_circuit_breakers_open",
				"Current number of per-author fanout circuit breakers not in CLOSED state.",
				[]string{"shard"}, nil,
			),
			outboxCountDesc: prometheus.NewDesc(
				"outbox_messages_count",
				"Number of messages in MySQL transactional outbox table by status.",
				[]string{"status"}, nil,
			),
			activeDirtyDesc: prometheus.NewDesc(
				"active_window_dirty_size",
				"Number of buffered dirty user IDs awaiting flush to Redis.",
				nil, nil,
			),
			activeCleanDesc: prometheus.NewDesc(
				"active_window_clean_size",
				"Number of cached clean active user IDs in local L1 window.",
				nil, nil,
			),
		}
		prometheus.MustRegister(c)
	})
}

func (c *runtimeStatsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.poolPendingDesc
	ch <- c.retryDepthDesc
	ch <- c.breakersOpenDesc
	ch <- c.outboxCountDesc
	ch <- c.activeDirtyDesc
	ch <- c.activeCleanDesc
}

func (c *runtimeStatsCollector) Collect(ch chan<- prometheus.Metric) {
	shard := ShardLabel()

	if c.hooks.FanoutStats != nil {
		stats := c.hooks.FanoutStats()
		ch <- prometheus.MustNewConstMetric(c.poolPendingDesc, prometheus.GaugeValue, asFloat(stats["fanout_pool_pending"]), shard)
		ch <- prometheus.MustNewConstMetric(c.retryDepthDesc, prometheus.GaugeValue, asFloat(stats["retry_queue_depth"]), shard)
		openCount := 0.0
		if m, ok := stats["breakers_not_closed"].(map[uint]string); ok {
			openCount = float64(len(m))
		}
		ch <- prometheus.MustNewConstMetric(c.breakersOpenDesc, prometheus.GaugeValue, openCount, shard)
	}

	if c.hooks.OutboxStats != nil {
		stats := c.getCachedOutboxStats()
		for _, status := range []string{"pending", "processing", "failed", "done"} {
			ch <- prometheus.MustNewConstMetric(c.outboxCountDesc, prometheus.GaugeValue, asFloat(stats[status]), status)
		}
	}

	if c.hooks.ActiveWindowStats != nil {
		stats := c.hooks.ActiveWindowStats()
		ch <- prometheus.MustNewConstMetric(c.activeDirtyDesc, prometheus.GaugeValue, asFloat(stats["dirty_count"]))
		ch <- prometheus.MustNewConstMetric(c.activeCleanDesc, prometheus.GaugeValue, asFloat(stats["clean_count"]))
	}
}

// getCachedOutboxStats 缓存 5s，避免多副本 Prometheus 高频抓取放大 MySQL COUNT 查询。
func (c *runtimeStatsCollector) getCachedOutboxStats() map[string]any {
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()
	if c.outboxCached != nil && time.Since(c.outboxCachedAt) < 5*time.Second {
		return c.outboxCached
	}
	c.outboxCached = c.hooks.OutboxStats()
	c.outboxCachedAt = time.Now()
	return c.outboxCached
}

func asFloat(v any) float64 {
	switch n := v.(type) {
	case int:
		return float64(n)
	case int32:
		return float64(n)
	case int64:
		return float64(n)
	case uint:
		return float64(n)
	case uint64:
		return float64(n)
	case float64:
		return n
	default:
		return 0
	}
}
