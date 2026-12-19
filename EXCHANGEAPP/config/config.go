package config

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/spf13/viper"
)

type Config struct {
	App struct {
		Name             string   `mapstructure:"name"`
		Port             string   `mapstructure:"port"`
		AdminPort        string   `mapstructure:"admin_port"`
		JWTSecret        string   `mapstructure:"jwtsecret"`
		CORSOrigins      []string `mapstructure:"cors_origins"`
		ShutdownDrainSec int      `mapstructure:"shutdown_drain_sec"`
	} `mapstructure:"app"`
	Database struct {
		Dsn          string `mapstructure:"dsn"`
		MaxIdleConns int    `mapstructure:"MaxIdleConns"`
		MaxOpenConns int    `mapstructure:"MaxOpenConns"`
	} `mapstructure:"database"`
	Redis struct {
		Addr     string `mapstructure:"addr"`
		Password string `mapstructure:"password"`
		DB       int    `mapstructure:"db"`
	} `mapstructure:"redis"`
	RabbitMQ struct {
		URL string `mapstructure:"url"`
	} `mapstructure:"rabbitmq"`
	Feed struct {
		// ===== 路由阈值：按粉丝量的 ABC 分层（写之前决策，不依赖运行时耗时）=====
		// A 类 < TierAMaxFollowers         同步推
		// B 类 TierAMaxFollowers~TierCMin  异步延迟推
		// C 类 >= TierCMinFollowers        不推，只写作者 outbox
		TierAMaxFollowers int `mapstructure:"tier_a_max_followers"`
		TierCMinFollowers int `mapstructure:"tier_c_min_followers"`

		// ===== 阈值反推依据（§4.6）=====
		// 可物化 inbox 上限 = InboxMemoryBudgetMB*1024*1024 / TimelineBytesPerUser
		InboxMemoryBudgetMB  int `mapstructure:"inbox_memory_budget_mb"`
		TimelineBytesPerUser int `mapstructure:"timeline_bytes_per_user"`
		// 日活用户数，用于把「可物化 inbox 上限」换算成阈值
		DauEstimate int `mapstructure:"dau_estimate"`

		TimelineMaxItems    int `mapstructure:"timeline_max_items"`
		TimelineTTLDays     int `mapstructure:"timeline_ttl_days"`
		ColdTimelineTTLDays int `mapstructure:"cold_timeline_ttl_days"`
		FanoutBatchSize     int `mapstructure:"fanout_batch_size"`
		// FanoutTimeoutMs 现在是纯保护机制（防单条消息永久阻塞消费者），
		// 不再充当降级触发器 —— 命中即告警，不再静默换策略（§4.2）
		FanoutTimeoutMs int `mapstructure:"fanout_timeout_ms"`
		CursorPageSize  int `mapstructure:"cursor_page_size"`

		// ===== C 类作者 outbox（§4.4）=====
		OutboxTTLDays  int `mapstructure:"outbox_ttl_days"`
		OutboxMaxItems int `mapstructure:"outbox_max_items"`
		// OutboxFetchLimit 每个大V单次读归并取多少条（控制 K 路归并的分母）
		OutboxFetchLimit int `mapstructure:"outbox_fetch_limit"`
		// MaxTierCAuthorsPerUser K 的硬上限（§8：一个用户关注的大V数有天然上限，超限按粉丝量截断）
		MaxTierCAuthorsPerUser int `mapstructure:"max_tier_c_authors_per_user"`
		// TierCSetCacheTTLSeconds 「我关注的大V集合」本地缓存 TTL（变更频率极低）
		TierCSetCacheTTLSeconds int `mapstructure:"tier_c_set_cache_ttl_seconds"`

		// ===== 维度二：只为活跃读者物化 inbox（§4.3）=====
		// MaterializeActiveOnly 为 true 时，fanout 只写活跃粉丝的 timeline
		MaterializeActiveOnly bool `mapstructure:"materialize_active_only"`

		// ===== 消费者背压（P7）=====
		ConsumerPrefetch int `mapstructure:"consumer_prefetch"`

		// ===== 失败重试（替代原来的 feed:degraded 死代码标记，P5）=====
		FanoutMaxRetries  int `mapstructure:"fanout_max_retries"`
		FanoutRetryScanMs int `mapstructure:"fanout_retry_scan_ms"`

		// ===== 云原生分片配置（支撑 FeedWorker StatefulSet / Operator）=====
		// ShardCount > 1 时启用分片队列：<queue_prefix>.<authorID % shard_count>
		// ShardCount <= 1 时退回单队列 feed.push.queue（兼容单机部署与已有测试）
		ShardCount  int    `mapstructure:"shard_count"`
		ShardID     int    `mapstructure:"shard_id"`
		QueuePrefix string `mapstructure:"queue_prefix"`
	} `mapstructure:"feed"`
}

var AppConfig *Config

// IsFeedSharded 返回当前是否启用多副本分片推送模式。
func (c Config) IsFeedSharded() bool {
	return c.Feed.ShardCount > 1
}

// FeedQueuePrefix 返回分片队列/路由键前缀（默认 feed.push.shard）。
func (c Config) FeedQueuePrefix() string {
	if c.Feed.QueuePrefix != "" {
		return c.Feed.QueuePrefix
	}
	return "feed.push.shard"
}

// ResolveShardID 解析当前 Feed Worker 应负责的分片号。
// 优先级：显式配置/flag (>= 0) > StatefulSet POD_NAME 末尾序号（如 feed-worker-2 -> 2）。
func ResolveShardID(configuredID int, podName string, shardCount int) (int, error) {
	if shardCount <= 1 {
		return -1, nil
	}
	shardID := configuredID
	if shardID < 0 && podName != "" {
		idx := strings.LastIndex(podName, "-")
		if idx == -1 || idx == len(podName)-1 {
			return -1, fmt.Errorf("cannot parse shard ordinal from POD_NAME=%q (expected <name>-<ordinal>)", podName)
		}
		parsed, err := strconv.Atoi(podName[idx+1:])
		if err != nil {
			return -1, fmt.Errorf("cannot parse shard ordinal from POD_NAME=%q: %w", podName, err)
		}
		shardID = parsed
	}
	if shardID < 0 || shardID >= shardCount {
		return -1, fmt.Errorf("invalid shard_id=%d for shard_count=%d (set FEED_SHARD_ID, --shard-id, or StatefulSet POD_NAME)", shardID, shardCount)
	}
	return shardID, nil
}

// InitConfig 加载配置，支持 12-Factor 环境变量覆盖：
//  1. 配置文件路径优先级：入参 configPath > 环境变量 CONFIG_PATH > ./config/config.yml
//  2. 所有配置项均可通过下划线环境变量覆盖，如：
//     DATABASE_DSN, REDIS_ADDR, REDIS_PASSWORD, RABBITMQ_URL, APP_JWTSECRET,
//     APP_PORT, APP_ADMIN_PORT, FEED_SHARD_COUNT, FEED_SHARD_ID, FEED_QUEUE_PREFIX
func InitConfig(configPath ...string) {
	v := viper.New()
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	// 默认值：确保即便 config.yml 缺省某些新字段，viper.Unmarshal 也能正确合并环境变量
	v.SetDefault("app.name", "ZhihuForum")
	v.SetDefault("app.port", "9090")
	v.SetDefault("app.admin_port", "9091")
	v.SetDefault("app.cors_origins", []string{"http://localhost:5173"})
	v.SetDefault("app.shutdown_drain_sec", 5)
	v.SetDefault("feed.shard_count", 1)
	v.SetDefault("feed.shard_id", -1)
	v.SetDefault("feed.queue_prefix", "feed.push.shard")

	// 显式绑定环境变量（Viper 只有绑定或存在 default/yaml key 时才会把 env 映射到 Unmarshal）
	bindEnvKeys(v,
		"app.name", "app.port", "app.admin_port", "app.jwtsecret", "app.cors_origins", "app.shutdown_drain_sec",
		"database.dsn", "database.MaxIdleConns", "database.MaxOpenConns",
		"redis.addr", "redis.password", "redis.db",
		"rabbitmq.url",
		"feed.tier_a_max_followers", "feed.tier_c_min_followers",
		"feed.inbox_memory_budget_mb", "feed.timeline_bytes_per_user", "feed.dau_estimate",
		"feed.timeline_max_items", "feed.timeline_ttl_days", "feed.cold_timeline_ttl_days",
		"feed.fanout_batch_size", "feed.fanout_timeout_ms", "feed.cursor_page_size",
		"feed.outbox_ttl_days", "feed.outbox_max_items", "feed.outbox_fetch_limit",
		"feed.max_tier_c_authors_per_user", "feed.tier_c_set_cache_ttl_seconds",
		"feed.materialize_active_only", "feed.consumer_prefetch",
		"feed.fanout_max_retries", "feed.fanout_retry_scan_ms",
		"feed.shard_count", "feed.shard_id", "feed.queue_prefix",
	)

	path := ""
	if len(configPath) > 0 && configPath[0] != "" {
		path = configPath[0]
	} else if envPath := os.Getenv("CONFIG_PATH"); envPath != "" {
		path = envPath
	}

	if path != "" {
		v.SetConfigFile(path)
	} else {
		v.SetConfigName("config")
		v.SetConfigType("yml")
		v.AddConfigPath("./config/")
	}

	if err := v.ReadInConfig(); err != nil {
		log.Fatalf("Error reading config file: %v", err)
	}

	cfg := &Config{}
	if err := v.Unmarshal(cfg); err != nil {
		log.Fatalf("Error unmarshalling config: %v", err)
	}

	// 支持通过逗号分隔的环境变量 APP_CORS_ORIGINS 覆盖列表
	if raw := os.Getenv("APP_CORS_ORIGINS"); raw != "" {
		parts := strings.Split(raw, ",")
		origins := make([]string, 0, len(parts))
		for _, p := range parts {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				origins = append(origins, trimmed)
			}
		}
		if len(origins) > 0 {
			cfg.App.CORSOrigins = origins
		}
	}

	AppConfig = cfg
}

func bindEnvKeys(v *viper.Viper, keys ...string) {
	for _, k := range keys {
		_ = v.BindEnv(k)
	}
}
