package services

import (
	"exchangeapp/config"
	"testing"
)

func TestRetryKeyForShard(t *testing.T) {
	if got := RetryKeyForShard(-1); got != "feed:fanout:retry" {
		t.Fatalf("unsharded key: got %q, want %q", got, "feed:fanout:retry")
	}
	if got := RetryKeyForShard(0); got != "feed:fanout:retry:shard:0" {
		t.Fatalf("shard 0 key: got %q, want %q", got, "feed:fanout:retry:shard:0")
	}
	if got := RetryKeyForShard(3); got != "feed:fanout:retry:shard:3" {
		t.Fatalf("shard 3 key: got %q, want %q", got, "feed:fanout:retry:shard:3")
	}
}

func TestBigVFanoutReaderSafeLifecycle(t *testing.T) {
	var cfg config.Config
	cfg.Feed.TierAMaxFollowers = 5000
	cfg.Feed.TierCMinFollowers = 500000

	reader := NewBigVFanoutReader(cfg)
	// API 角色的只读实例 Start/Stats/Stop 必须安全无 panic，且不启动 worker pool
	reader.Start()
	_ = reader.Stats()
	reader.Stop()
	if reader.pool != nil || reader.retry != nil {
		t.Fatalf("reader instance should not allocate worker pool or retry worker")
	}
}
