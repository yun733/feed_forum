package config

import (
	"path/filepath"
	"testing"
)

func TestResolveShardID(t *testing.T) {
	// 单队列模式（shardCount <= 1）：返回 -1
	if id, err := ResolveShardID(-1, "", 1); err != nil || id != -1 {
		t.Fatalf("unsharded mode: got (%d, %v), want (-1, nil)", id, err)
	}

	// 显式指定 shardID 优先于 POD_NAME
	if id, err := ResolveShardID(2, "feed-worker-0", 4); err != nil || id != 2 {
		t.Fatalf("explicit shardID: got (%d, %v), want (2, nil)", id, err)
	}

	// StatefulSet POD_NAME 解析
	if id, err := ResolveShardID(-1, "zhihu-feed-worker-3", 4); err != nil || id != 3 {
		t.Fatalf("pod name ordinal: got (%d, %v), want (3, nil)", id, err)
	}

	// 越界 / 缺失 / 非法名称应报错
	badCases := []struct {
		name  string
		cfgID int
		pod   string
		count int
	}{
		{"missing both", -1, "", 4},
		{"out of range", 4, "", 4},
		{"pod out of range", -1, "feed-worker-5", 4},
		{"non-numeric suffix", -1, "feed-worker-abc", 4},
		{"no dash", -1, "feedworker", 4},
	}
	for _, tc := range badCases {
		if id, err := ResolveShardID(tc.cfgID, tc.pod, tc.count); err == nil {
			t.Errorf("%s: expected error, got shardID=%d", tc.name, id)
		}
	}
}

func TestInitConfigEnvOverrides(t *testing.T) {
	t.Setenv("DATABASE_DSN", "user:pass@tcp(mysql.infra.svc:3306)/forum")
	t.Setenv("REDIS_ADDR", "redis.infra.svc:6379")
	t.Setenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq.infra.svc:5672/")
	t.Setenv("APP_ADMIN_PORT", "9191")
	t.Setenv("FEED_SHARD_COUNT", "4")
	t.Setenv("FEED_SHARD_ID", "2")
	t.Setenv("APP_CORS_ORIGINS", "http://a.example.com, http://b.example.com")

	cfgPath := filepath.Join(".", "config.yml")
	InitConfig(cfgPath)

	if AppConfig.Database.Dsn != "user:pass@tcp(mysql.infra.svc:3306)/forum" {
		t.Errorf("DATABASE_DSN override failed: got %q", AppConfig.Database.Dsn)
	}
	if AppConfig.Redis.Addr != "redis.infra.svc:6379" {
		t.Errorf("REDIS_ADDR override failed: got %q", AppConfig.Redis.Addr)
	}
	if AppConfig.RabbitMQ.URL != "amqp://guest:guest@rabbitmq.infra.svc:5672/" {
		t.Errorf("RABBITMQ_URL override failed: got %q", AppConfig.RabbitMQ.URL)
	}
	if AppConfig.App.AdminPort != "9191" {
		t.Errorf("APP_ADMIN_PORT override failed: got %q", AppConfig.App.AdminPort)
	}
	if !AppConfig.IsFeedSharded() || AppConfig.Feed.ShardCount != 4 || AppConfig.Feed.ShardID != 2 {
		t.Errorf("shard overrides failed: count=%d id=%d", AppConfig.Feed.ShardCount, AppConfig.Feed.ShardID)
	}
	if len(AppConfig.App.CORSOrigins) != 2 || AppConfig.App.CORSOrigins[1] != "http://b.example.com" {
		t.Errorf("APP_CORS_ORIGINS override failed: got %+v", AppConfig.App.CORSOrigins)
	}
}
