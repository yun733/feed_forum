package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestGinMiddlewareUsesRouteTemplateNotRawPath(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(GinMiddleware())
	r.GET("/api/articles/:id", func(c *gin.Context) {
		c.String(http.StatusOK, "ok")
	})
	r.GET("/healthz", func(c *gin.Context) {
		c.String(http.StatusOK, "alive")
	})

	before := testutil.ToFloat64(HTTPRequestsTotal.WithLabelValues("GET", "/api/articles/:id", "200"))

	for _, path := range []string{"/api/articles/101", "/api/articles/202", "/healthz"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("path %s: status=%d", path, w.Code)
		}
	}

	after := testutil.ToFloat64(HTTPRequestsTotal.WithLabelValues("GET", "/api/articles/:id", "200"))
	if after-before != 2 {
		t.Fatalf("expected template route count +2, got +%v", after-before)
	}
}

func TestBusinessMetricsAndHandlerExposure(t *testing.T) {
	RecordFeedRead("timeline", 3)
	RecordFeedRead("outbox_l1", 1)
	RecordFanoutRoute("sync_push")
	RecordFanoutFollowers(12, 8)
	RecordFanoutYield()
	RecordReturningRebuild(true)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w := httptest.NewRecorder()
	Handler().ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("metrics handler status=%d", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		`feed_read_source_total{source="timeline"}`,
		`feed_read_source_total{source="outbox_l1"}`,
		`feed_fanout_route_total{shard="all",strategy="sync_push"}`,
		`feed_fanout_followers_total{result="pushed",shard="all"}`,
		`feed_fanout_followers_total{result="skipped_inactive",shard="all"}`,
		`feed_fanout_yield_total{shard="all"}`,
		`feed_returning_rebuild_total{result="ok"}`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("expected /metrics output to contain %q", want)
		}
	}
}
