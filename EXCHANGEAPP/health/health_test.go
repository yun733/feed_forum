package health

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestLivenessIgnoresDependencyFailures(t *testing.T) {
	s := NewState(Options{Role: "api", RequireDB: true, RequireRedis: true, RequireMQ: true})
	s.pingDB = func(context.Context) error { return errors.New("mysql down") }
	s.pingRedis = func(context.Context) error { return errors.New("redis down") }
	s.checkMQ = func() bool { return false }

	rec := httptest.NewRecorder()
	s.HealthzHandler(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz must stay 200 even when deps are down, got %d", rec.Code)
	}
}

func TestReadinessRolePolicyAndDraining(t *testing.T) {
	// API 角色：MySQL 正常、MQ 宕机（可走 Outbox 兜底）→ 依然 ready，但标记 rabbitmq degraded
	apiState := NewState(Options{
		Role:         "api",
		RequireDB:    true,
		RequireRedis: false,
		RequireMQ:    false,
		CacheTTL:     time.Millisecond,
	})
	apiState.pingDB = func(context.Context) error { return nil }
	apiState.pingRedis = func(context.Context) error { return nil }
	apiState.checkMQ = func() bool { return false }

	rec := httptest.NewRecorder()
	apiState.ReadyzHandler(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("api readiness should stay 200 when only MQ is down (outbox fallback), got %d: %s", rec.Code, rec.Body.String())
	}
	var report ReadinessReport
	if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	if report.Checks["rabbitmq"].Status != "degraded" {
		t.Errorf("expected rabbitmq status=degraded, got %+v", report.Checks["rabbitmq"])
	}

	// 进入 draining → 立刻 503（绕过缓存）
	apiState.SetDraining()
	recDrain := httptest.NewRecorder()
	apiState.ReadyzHandler(recDrain, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recDrain.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining pod must immediately return 503, got %d", recDrain.Code)
	}

	// Worker 角色：MQ 宕机 → 必须返回 503
	workerState := NewState(Options{
		Role:         "feed-worker",
		RequireDB:    true,
		RequireRedis: true,
		RequireMQ:    true,
	})
	workerState.pingDB = func(context.Context) error { return nil }
	workerState.pingRedis = func(context.Context) error { return nil }
	workerState.checkMQ = func() bool { return false }

	recWorker := httptest.NewRecorder()
	workerState.ReadyzHandler(recWorker, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recWorker.Code != http.StatusServiceUnavailable {
		t.Fatalf("feed-worker must return 503 when MQ is down, got %d", recWorker.Code)
	}
}
