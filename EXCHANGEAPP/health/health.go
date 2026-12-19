package health

import (
	"context"
	"encoding/json"
	"exchangeapp/global"
	"exchangeapp/metrics"
	"exchangeapp/mq"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Options 定义不同角色的就绪探针强依赖策略：
//   - api 角色：MySQL 是强依赖（挂了必须摘流）；Redis 挂了读路径可降级回查 MySQL，
//     RabbitMQ 挂了可写 Outbox 兜底，因此 Redis/MQ 故障记为 degraded 而非直接摘流。
//   - feed-worker / async-worker 角色：依赖 RabbitMQ + Redis + MySQL，缺一不可消费。
type Options struct {
	Role         string
	RequireDB    bool
	RequireRedis bool
	RequireMQ    bool
	CheckTimeout time.Duration
	CacheTTL     time.Duration
}

// CheckResult 单项依赖检查结果
type CheckResult struct {
	Status   string `json:"status"` // ok | degraded | fail
	Required bool   `json:"required"`
	Error    string `json:"error,omitempty"`
}

// ReadinessReport /readyz 返回体，方便 kubectl exec/logs 与监控排障
type ReadinessReport struct {
	Status string                 `json:"status"` // ready | draining | not_ready
	Role   string                 `json:"role"`
	Checks map[string]CheckResult `json:"checks,omitempty"`
}

// State 维护进程存活、优雅下线摘流状态及带缓存的依赖探测。
type State struct {
	opts     Options
	draining atomic.Bool

	// 可注入探测函数，便于单元测试
	pingDB    func(ctx context.Context) error
	pingRedis func(ctx context.Context) error
	checkMQ   func() bool

	cacheMu    sync.Mutex
	cachedAt   time.Time
	cachedOK   bool
	cachedBody ReadinessReport
}

// NewState 创建探针状态管理器
func NewState(opts Options) *State {
	if opts.CheckTimeout <= 0 {
		opts.CheckTimeout = 500 * time.Millisecond
	}
	if opts.CacheTTL <= 0 {
		opts.CacheTTL = 1 * time.Second
	}
	return &State{
		opts:      opts,
		pingDB:    defaultPingDB,
		pingRedis: defaultPingRedis,
		checkMQ:   mq.IsConnected,
	}
}

// SetDraining 标记进程进入优雅下线摘流阶段，/readyz 将立刻返回 503。
func (s *State) SetDraining() {
	s.draining.Store(true)
}

// IsDraining 返回是否正在摘流
func (s *State) IsDraining() bool {
	return s.draining.Load()
}

// HealthzHandler 存活/启动探针（Liveness & Startup Probe）。
//
// 原则：Liveness 绝对不能检查 MySQL/Redis/RabbitMQ 等外部依赖！
// 外部依赖抖动时重启 Pod 只会制造冷启动风暴和连接风暴（Cascading Failure）。
// Liveness 只回答一个问题：「进程本身还活着、HTTP 事件循环没死锁吗？」
func (s *State) HealthzHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"status": "alive",
		"role":   s.opts.Role,
	})
}

// ReadyzHandler 就绪探针（Readiness Probe）。
// 检查优雅下线状态和当前角色的强依赖，带短缓存防探针压垮 DB/Redis。
func (s *State) ReadyzHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if s.IsDraining() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(ReadinessReport{
			Status: "draining",
			Role:   s.opts.Role,
		})
		return
	}

	ok, report := s.evaluateReadiness(r.Context())
	if ok {
		w.WriteHeader(http.StatusOK)
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(report)
}

func (s *State) evaluateReadiness(parentCtx context.Context) (bool, ReadinessReport) {
	s.cacheMu.Lock()
	if !s.cachedAt.IsZero() && time.Since(s.cachedAt) < s.opts.CacheTTL {
		ok, body := s.cachedOK, s.cachedBody
		s.cacheMu.Unlock()
		return ok, body
	}
	s.cacheMu.Unlock()

	ctx, cancel := context.WithTimeout(parentCtx, s.opts.CheckTimeout)
	defer cancel()

	checks := make(map[string]CheckResult, 3)
	ready := true

	// 1. MySQL
	if err := s.pingDB(ctx); err != nil {
		status := "degraded"
		if s.opts.RequireDB {
			status = "fail"
			ready = false
		}
		checks["mysql"] = CheckResult{Status: status, Required: s.opts.RequireDB, Error: err.Error()}
	} else {
		checks["mysql"] = CheckResult{Status: "ok", Required: s.opts.RequireDB}
	}

	// 2. Redis
	if err := s.pingRedis(ctx); err != nil {
		status := "degraded"
		if s.opts.RequireRedis {
			status = "fail"
			ready = false
		}
		checks["redis"] = CheckResult{Status: status, Required: s.opts.RequireRedis, Error: err.Error()}
	} else {
		checks["redis"] = CheckResult{Status: "ok", Required: s.opts.RequireRedis}
	}

	// 3. RabbitMQ
	if !s.checkMQ() {
		status := "degraded"
		if s.opts.RequireMQ {
			status = "fail"
			ready = false
		}
		checks["rabbitmq"] = CheckResult{Status: status, Required: s.opts.RequireMQ, Error: "connection closed or nil"}
	} else {
		checks["rabbitmq"] = CheckResult{Status: "ok", Required: s.opts.RequireMQ}
	}

	report := ReadinessReport{
		Status: "ready",
		Role:   s.opts.Role,
		Checks: checks,
	}
	if !ready {
		report.Status = "not_ready"
	}

	s.cacheMu.Lock()
	s.cachedAt = time.Now()
	s.cachedOK = ready
	s.cachedBody = report
	s.cacheMu.Unlock()

	return ready, report
}

// NewAdminServer 创建内部管理端口服务（默认 :9091），统一挂载 /healthz、/readyz，
// 后续 Phase 3 的 Prometheus /metrics 也会挂在这个独立内部端口上。
func NewAdminServer(addr string, state *State) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", state.HealthzHandler)
	mux.HandleFunc("/readyz", state.ReadyzHandler)
	mux.Handle("/metrics", metrics.Handler())
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
}

func defaultPingDB(ctx context.Context) error {
	if global.Db == nil {
		return context.DeadlineExceeded
	}
	sqlDB, err := global.Db.DB()
	if err != nil {
		return err
	}
	return sqlDB.PingContext(ctx)
}

func defaultPingRedis(ctx context.Context) error {
	if global.RedisDB == nil {
		return context.DeadlineExceeded
	}
	return global.RedisDB.Ping(ctx).Err()
}
