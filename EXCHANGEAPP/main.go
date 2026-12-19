package main

import (
	"context"
	"exchangeapp/config"
	"exchangeapp/controllers"
	"exchangeapp/global"
	"exchangeapp/health"
	"exchangeapp/metrics"
	"exchangeapp/mq"
	"exchangeapp/router"
	"exchangeapp/services"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

const (
	roleAll         = "all"
	roleAPI         = "api"
	roleFeedWorker  = "feed-worker"
	roleAsyncWorker = "async-worker"
	roleMigrate     = "migrate"
)

func main() {
	defaultRole := os.Getenv("APP_ROLE")
	if defaultRole == "" {
		defaultRole = roleAll
	}
	roleFlag := flag.String("role", defaultRole, "runtime role: all | api | feed-worker | async-worker | migrate")
	configFlag := flag.String("config", "", "path to config yaml (overrides CONFIG_PATH and ./config/config.yml)")
	shardIDFlag := flag.Int("shard-id", -1, "explicit feed shard id for feed-worker (overrides FEED_SHARD_ID / POD_NAME)")
	flag.Parse()

	role := *roleFlag
	switch role {
	case roleAll, roleAPI, roleFeedWorker, roleAsyncWorker, roleMigrate:
	default:
		log.Fatalf("[Main] Unknown role %q (supported: all, api, feed-worker, async-worker, migrate)", role)
	}

	config.InitConfig(*configFlag)

	// 命令行 --shard-id 优先级最高
	if *shardIDFlag >= 0 {
		config.AppConfig.Feed.ShardID = *shardIDFlag
	}

	// ========== migrate 角色：仅执行 Schema 迁移与索引校验后退出 ==========
	if role == roleMigrate {
		log.Println("[Main] Running in migrate role...")
		config.ConnectDB()
		config.MigrateDB()
		closeInfra()
		log.Println("[Main] Migration completed successfully")
		return
	}

	// feed-worker 分片模式启动前先校验/解析分片序号（支持 StatefulSet POD_NAME）
	if role == roleFeedWorker && config.AppConfig.IsFeedSharded() {
		shardID, err := config.ResolveShardID(
			config.AppConfig.Feed.ShardID,
			os.Getenv("POD_NAME"),
			config.AppConfig.Feed.ShardCount,
		)
		if err != nil {
			log.Fatalf("[Main] Failed to resolve shard id: %v", err)
		}
		config.AppConfig.Feed.ShardID = shardID
		log.Printf("[Main] Resolved feed-worker shard=%d/%d (POD_NAME=%q)",
			shardID, config.AppConfig.Feed.ShardCount, os.Getenv("POD_NAME"))
	}

	// ========== 初始化基础设施 ==========
	if role == roleAll {
		config.InitDB() // 单机兼容模式：连接 + 自动迁移
	} else {
		config.ConnectDB() // 云原生多副本模式：跳过 DDL，由 migrate Job 统一迁移
	}
	config.InitRedis()
	mq.InitRabbitMQ(config.AppConfig.RabbitMQ.URL)

	// 管理生命周期的根 context（收到 SIGTERM/SIGINT 时取消）
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	var (
		outboxSvc  *services.OutboxService
		consumerWG sync.WaitGroup
		httpSrv    *http.Server
	)

	// ========== 探针状态（区分 API 与 Worker 的强依赖边界）==========
	healthOpts := health.Options{
		Role:         role,
		RequireDB:    true,
		RequireRedis: role == roleFeedWorker || role == roleAsyncWorker,
		RequireMQ:    role == roleFeedWorker || role == roleAsyncWorker,
	}
	healthState := health.NewState(healthOpts)

	// ========== 按角色装配服务与消费者 ==========
	switch role {
	case roleAll:
		controllers.InitFeedServices()
		outboxSvc = startOutbox(true)
		controllers.StartFeedConsumerWithContext(rootCtx, &consumerWG)
		startNotifyConsumer(rootCtx, &consumerWG)
		startLikeSyncConsumer(rootCtx, &consumerWG)
		httpSrv = startHTTPServer(healthState)

	case roleAPI:
		controllers.InitFeedReadServices(rootCtx)
		outboxSvc = startOutbox(true)
		httpSrv = startHTTPServer(healthState)

	case roleFeedWorker:
		controllers.InitFeedWorkerServices()
		controllers.StartFeedConsumerWithContext(rootCtx, &consumerWG)

	case roleAsyncWorker:
		// 点赞落库消费者会发布通知消息，注册 Outbox 兜底确保不丢通知
		outboxSvc = startOutbox(false)
		startNotifyConsumer(rootCtx, &consumerWG)
		startLikeSyncConsumer(rootCtx, &consumerWG)
	}

	// 桥接现有业务服务的 Stats() 到 Prometheus /metrics（按角色只采集本进程真正运行的组件）
	var statsHooks metrics.RuntimeStatsHooks
	if controllers.BigVSvc != nil && (role == roleFeedWorker || role == roleAll) {
		statsHooks.FanoutStats = controllers.BigVSvc.Stats
	}
	if outboxSvc != nil {
		statsHooks.OutboxStats = outboxSvc.GetStats
	}
	if controllers.ActiveWin != nil {
		statsHooks.ActiveWindowStats = controllers.ActiveWin.Stats
	}
	metrics.RegisterRuntimeStatsCollector(statsHooks)

	// 内部管理端口（/healthz、/readyz、/metrics）
	adminPort := config.AppConfig.App.AdminPort
	if adminPort == "" {
		adminPort = "9091"
	}
	adminSrv := health.NewAdminServer(":"+adminPort, healthState)
	go func() {
		log.Printf("[Main] Admin/probe server listening on :%s (role=%s)", adminPort, role)
		if err := adminSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[Main] Admin server listen error: %v", err)
		}
	}()

	// ========== 优雅关闭（同时监听 SIGTERM 与 SIGINT）==========
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)
	sig := <-quit
	log.Printf("[Main] Received signal %v, starting graceful shutdown (role=%s)...", sig, role)

	// 1. 立刻将 /readyz 翻为 503，通知 K8s EndpointSlice 摘除流量
	healthState.SetDraining()

	// 2. HTTP 服务等待 kube-proxy / Ingress 摘流传播窗口，避免滚动更新期间 502/Connection Refused
	if httpSrv != nil && config.AppConfig.App.ShutdownDrainSec > 0 {
		drain := time.Duration(config.AppConfig.App.ShutdownDrainSec) * time.Second
		log.Printf("[Main] Draining HTTP traffic for %v before stopping server...", drain)
		time.Sleep(drain)
	}

	// 3. 停止接收新 HTTP 请求并等待在途请求完成
	if httpSrv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			log.Printf("[Main] HTTP server forced shutdown: %v", err)
		}
		cancel()
	}

	// 4. 取消所有 MQ 消费者与跨 Pod 缓存订阅，等待在途消息处理完并 Ack
	rootCancel()
	consumerWG.Wait()

	// 5. 停止后台组件：Outbox 扫描器 → Feed Worker 池/重试器 → 活跃窗口（刷盘剩余 dirty）
	if outboxSvc != nil {
		outboxSvc.Stop()
	}
	if controllers.BigVSvc != nil {
		controllers.BigVSvc.Stop()
	}
	if controllers.ActiveWin != nil {
		controllers.ActiveWin.Stop()
	}

	// 6. 关闭内部管理端口与底层连接
	adminCtx, adminCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = adminSrv.Shutdown(adminCtx)
	adminCancel()

	closeInfra()
	log.Printf("[Main] Server exited cleanly (role=%s)", role)
}

func startOutbox(startScanner bool) *services.OutboxService {
	svc := services.NewOutboxService(5 * time.Second)
	mq.OutboxFallbackFunc = func(routingKey string, body []byte) error {
		return svc.Enqueue(routingKey, body, 10)
	}
	if startScanner {
		svc.Start()
		log.Println("[Main] Outbox scanner started and fallback registered")
		return svc
	}
	log.Println("[Main] Outbox fallback registered (enqueue-only)")
	return nil
}

func startHTTPServer(hs *health.State) *http.Server {
	r := router.SetupRouterWithHealth(hs)
	port := config.AppConfig.App.Port
	if port == "" {
		port = "8080"
	}
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           r,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Printf("[Main] HTTP API server starting on :%s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[Main] HTTP listen error: %v", err)
		}
	}()
	return srv
}

func startNotifyConsumer(ctx context.Context, wg *sync.WaitGroup) {
	wg.Add(1)
	go controllers.ConsumeNotificationsWithContext(ctx, wg)
	log.Println("[Main] Notify consumer started")
}

func startLikeSyncConsumer(ctx context.Context, wg *sync.WaitGroup) {
	wg.Add(1)
	go controllers.SyncLikesConsumerWithContext(ctx, wg)
	log.Println("[Main] Like sync consumer started")
}

func closeInfra() {
	mq.Close()
	if global.RedisDB != nil {
		_ = global.RedisDB.Close()
	}
	if global.Db != nil {
		if sqlDB, err := global.Db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
}
