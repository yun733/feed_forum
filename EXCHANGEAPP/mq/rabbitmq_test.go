package mq

import (
	"context"
	"errors"
	"exchangeapp/config"
	"exchangeapp/global"
	"testing"
	"time"
)

func TestFeedPushRoutingKey(t *testing.T) {
	// nil 或未分片配置 → 保持兼容单队列路由键
	if got := FeedPushRoutingKey(nil, 42); got != RoutingKeyFeedPush {
		t.Fatalf("nil config: got %q, want %q", got, RoutingKeyFeedPush)
	}

	unsharded := &config.Config{}
	unsharded.Feed.ShardCount = 1
	if got := FeedPushRoutingKey(unsharded, 42); got != RoutingKeyFeedPush {
		t.Fatalf("unsharded: got %q, want %q", got, RoutingKeyFeedPush)
	}

	// 分片模式：按 authorID % shardCount 确定性路由
	sharded := &config.Config{}
	sharded.Feed.ShardCount = 4
	sharded.Feed.QueuePrefix = "feed.push.shard"

	cases := []struct {
		authorID uint
		want     string
	}{
		{0, "feed.push.shard.0"},
		{1, "feed.push.shard.1"},
		{4, "feed.push.shard.0"},
		{7, "feed.push.shard.3"},
		{102, "feed.push.shard.2"},
	}
	for _, tc := range cases {
		if got := FeedPushRoutingKey(sharded, tc.authorID); got != tc.want {
			t.Errorf("authorID=%d: got %q, want %q", tc.authorID, got, tc.want)
		}
	}
}

func TestNextBackoff(t *testing.T) {
	want := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		15 * time.Second,
		15 * time.Second,
	}
	for i, w := range want {
		if got := NextBackoff(i); got != w {
			t.Errorf("attempt=%d: got %v, want %v", i, got, w)
		}
	}
	if got := NextBackoff(-1); got != reconnectInitialDelay {
		t.Errorf("negative attempt: got %v, want %v", got, reconnectInitialDelay)
	}
}

func TestWaitForConnection_CancelContext(t *testing.T) {
	resetTestConnState()
	t.Cleanup(resetTestConnState)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	conn, err := WaitForConnection(ctx)
	if conn != nil {
		t.Fatalf("expected nil conn, got %v", conn)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

func TestWaitForConnection_UnblocksOnClose(t *testing.T) {
	resetTestConnState()
	t.Cleanup(resetTestConnState)

	errCh := make(chan error, 1)
	go func() {
		_, err := WaitForConnection(context.Background())
		errCh <- err
	}()

	time.Sleep(20 * time.Millisecond)
	Close()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled after Close, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitForConnection did not unblock after Close()")
	}
}

func resetTestConnState() {
	publishMu.Lock()
	connMu.Lock()
	global.RabbitMQConn = nil
	global.RabbitMQCh = nil
	publishConfirms = nil
	publishSeq = 0
	closed = false
	stopCh = make(chan struct{})
	readyCh = make(chan struct{})
	connMu.Unlock()
	publishMu.Unlock()
}
