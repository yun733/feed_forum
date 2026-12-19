package mq

import (
	"context"
	"errors"
	"exchangeapp/config"
	"exchangeapp/global"
	"fmt"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	ExchangeName  = "zhihu.topic"
	FeedPushQueue = "feed.push.queue"
	NotifyQueue   = "notification.queue"
	LikeSyncQueue = "like.sync.queue"

	RoutingKeyFeedPush = "feed.push.article"
	RoutingKeyNotify   = "notification.*"
	RoutingKeyLikeSync = "like.sync"

	publishConfirmTimeout = 5 * time.Second
	dialTimeout           = 5 * time.Second
	reconnectInitialDelay = 1 * time.Second
	reconnectMaxDelay     = 15 * time.Second
)

// OutboxFallbackFunc Outbox 兜底回调：当 Publish 失败时调用
var OutboxFallbackFunc func(routingKey string, body []byte) error

// publishMu 串行化全局发布 Channel 的 Publish + Confirm 等待。
// amqp091-go 的同一个 Channel 不是 goroutine-safe 的，且 NotifyPublish 是按序确认，
// 不加锁在高并发发文/点赞/通知时会出现竞态甚至 channel 异常关闭。
var (
	publishMu       sync.Mutex
	publishConfirms <-chan amqp.Confirmation
	publishSeq      uint64
)

// connMu 保护连接生命周期、自动重连状态与就绪广播通道（绝不在持锁期间做网络 IO）。
var (
	connMu  sync.RWMutex
	mqURL   string
	readyCh chan struct{}
	stopCh  chan struct{}
	closed  bool
)

// InitRabbitMQ 建立连接、声明交换机和队列、开启 Publisher Confirms，
// 并启动后台 NotifyClose 监听协程：Broker 断连/重启后按指数退避自动重连并重建拓扑。
// 当启用分片模式（shard_count > 1）时，预先声明并绑定全部 0..N-1 分片队列，
// 避免 API 先于某个 Worker Pod 启动时消息无队列可路由。
func InitRabbitMQ(url string) {
	conn, ch, confirms, err := dialAndSetup(url)
	if err != nil {
		log.Fatalf("failed to initialize RabbitMQ: %v", err)
	}

	publishMu.Lock()
	connMu.Lock()
	mqURL = url
	closed = false
	stopCh = make(chan struct{})
	readyCh = make(chan struct{})
	global.RabbitMQConn = conn
	global.RabbitMQCh = ch
	publishConfirms = confirms
	publishSeq = 0
	markReadyLocked()
	localStop := stopCh
	connMu.Unlock()
	publishMu.Unlock()

	go watchAndReconnect(conn, ch, localStop)
	log.Println("RabbitMQ initialized successfully (auto-reconnect enabled)")
}

// dialAndSetup 建立新连接、发布 Channel，声明交换机与全部队列并启用 Publisher Confirms。
// 该函数只执行网络 IO，不持有任何全局锁。
func dialAndSetup(url string) (*amqp.Connection, *amqp.Channel, <-chan amqp.Confirmation, error) {
	conn, err := amqp.DialConfig(url, amqp.Config{
		Dial: amqp.DefaultDial(dialTimeout),
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("dial: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, nil, nil, fmt.Errorf("open channel: %w", err)
	}

	if err := declareTopology(ch); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, nil, nil, err
	}

	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, nil, nil, fmt.Errorf("enable publisher confirms: %w", err)
	}

	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	return conn, ch, confirms, nil
}

func declareTopology(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(
		ExchangeName, "topic", true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare exchange %s: %w", ExchangeName, err)
	}

	if config.AppConfig != nil && config.AppConfig.IsFeedSharded() {
		prefix := config.AppConfig.FeedQueuePrefix()
		for i := 0; i < config.AppConfig.Feed.ShardCount; i++ {
			qName := FeedShardQueueName(prefix, i)
			if err := declareQueue(ch, qName, qName); err != nil {
				return err
			}
		}
		log.Printf("[MQ] Declared %d sharded feed queues (%s.0..%d)",
			config.AppConfig.Feed.ShardCount, prefix, config.AppConfig.Feed.ShardCount-1)
	} else {
		if err := declareQueue(ch, FeedPushQueue, RoutingKeyFeedPush); err != nil {
			return err
		}
	}

	if err := declareQueue(ch, NotifyQueue, RoutingKeyNotify); err != nil {
		return err
	}
	if err := declareQueue(ch, LikeSyncQueue, RoutingKeyLikeSync); err != nil {
		return err
	}
	return nil
}

// watchAndReconnect 监听底层 AMQP 连接与发布 Channel 断连事件。
// 一旦检测到非主动关闭的断连，按指数退避循环重连并重新声明队列，成功后广播唤醒全部消费者。
func watchAndReconnect(conn *amqp.Connection, pubCh *amqp.Channel, stop <-chan struct{}) {
	for {
		connClose := conn.NotifyClose(make(chan *amqp.Error, 1))
		chClose := pubCh.NotifyClose(make(chan *amqp.Error, 1))

		select {
		case <-stop:
			return
		case amqpErr, ok := <-connClose:
			if isStopped(stop) {
				return
			}
			log.Printf("[MQ] Connection closed (ok=%v, err=%v), starting auto-reconnect...", ok, amqpErr)
		case amqpErr, ok := <-chClose:
			if isStopped(stop) {
				return
			}
			log.Printf("[MQ] Publish channel closed (ok=%v, err=%v), starting auto-reconnect...", ok, amqpErr)
		}

		// 将就绪通道置为未就绪，阻止消费者空转，并清理残余旧连接
		connMu.Lock()
		if closed {
			connMu.Unlock()
			return
		}
		ensureNotReadyLocked()
		url := mqURL
		connMu.Unlock()

		_ = pubCh.Close()
		_ = conn.Close()

		// 指数退避重连：1s -> 2s -> 4s -> 8s -> 15s
		attempt := 0
		for {
			delay := NextBackoff(attempt)
			timer := time.NewTimer(delay)
			select {
			case <-stop:
				timer.Stop()
				return
			case <-timer.C:
			}

			newConn, newCh, newConfirms, err := dialAndSetup(url)
			if err != nil {
				attempt++
				log.Printf("[MQ] Reconnect attempt %d failed (next retry in %v): %v",
					attempt, NextBackoff(attempt), err)
				continue
			}

			publishMu.Lock()
			connMu.Lock()
			if closed {
				connMu.Unlock()
				publishMu.Unlock()
				_ = newCh.Close()
				_ = newConn.Close()
				return
			}
			global.RabbitMQConn = newConn
			global.RabbitMQCh = newCh
			publishConfirms = newConfirms
			publishSeq = 0
			markReadyLocked()
			connMu.Unlock()
			publishMu.Unlock()

			conn = newConn
			pubCh = newCh
			log.Printf("[MQ] Reconnected to RabbitMQ successfully after %d retries", attempt+1)
			break
		}
	}
}

// NextBackoff 计算第 attempt 次重试（从 0 开始）的指数退避时长：1s, 2s, 4s, 8s, 15s...
func NextBackoff(attempt int) time.Duration {
	if attempt <= 0 {
		return reconnectInitialDelay
	}
	d := reconnectInitialDelay
	for i := 0; i < attempt; i++ {
		if d >= reconnectMaxDelay/2 {
			return reconnectMaxDelay
		}
		d *= 2
	}
	if d > reconnectMaxDelay {
		return reconnectMaxDelay
	}
	return d
}

func isStopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

func ensureNotReadyLocked() {
	if readyCh == nil {
		readyCh = make(chan struct{})
		return
	}
	select {
	case <-readyCh:
		readyCh = make(chan struct{})
	default:
	}
}

func markReadyLocked() {
	if readyCh == nil {
		readyCh = make(chan struct{})
	}
	select {
	case <-readyCh:
	default:
		close(readyCh)
	}
}

// WaitForConnection 阻塞等待直到 RabbitMQ 连接可用，或 ctx 取消 / MQ 主动关闭。
// 供所有消费者在断连恢复后自动重新创建 Channel 并订阅队列，避免变成僵尸 Pod。
func WaitForConnection(ctx context.Context) (*amqp.Connection, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		connMu.Lock()
		if closed {
			connMu.Unlock()
			return nil, context.Canceled
		}
		if global.RabbitMQConn != nil && !global.RabbitMQConn.IsClosed() {
			conn := global.RabbitMQConn
			connMu.Unlock()
			return conn, nil
		}
		// 若连接已断而 watchAndReconnect 尚未重置 readyCh，这里幂等置为未就绪防空转
		ensureNotReadyLocked()
		waitCh := readyCh
		localStop := stopCh
		connMu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-localStop:
			return nil, context.Canceled
		case <-waitCh:
		}
	}
}

// Close 优雅关闭 RabbitMQ 连接与后台自动重连协程。
func Close() {
	publishMu.Lock()
	connMu.Lock()
	if !closed {
		closed = true
		if stopCh != nil {
			select {
			case <-stopCh:
			default:
				close(stopCh)
			}
		}
	}
	ch := global.RabbitMQCh
	conn := global.RabbitMQConn
	global.RabbitMQCh = nil
	global.RabbitMQConn = nil
	publishConfirms = nil
	connMu.Unlock()
	publishMu.Unlock()

	if ch != nil {
		_ = ch.Close()
	}
	if conn != nil {
		_ = conn.Close()
	}
}

// IsConnected 检查 RabbitMQ 连接是否仍存活（供 /readyz 探针使用）。
func IsConnected() bool {
	connMu.RLock()
	defer connMu.RUnlock()
	return global.RabbitMQConn != nil && !global.RabbitMQConn.IsClosed()
}

// FeedShardQueueName 返回指定分片的队列名 / 精确路由键（如 feed.push.shard.2）。
func FeedShardQueueName(prefix string, shardID int) string {
	if prefix == "" {
		prefix = "feed.push.shard"
	}
	return fmt.Sprintf("%s.%d", prefix, shardID)
}

// FeedPushRoutingKey 根据配置计算文章推送的路由键：
//   - 未分片（shard_count <= 1）：返回 feed.push.article（单队列兼容模式）
//   - 已分片（shard_count > 1）：按 authorID % shardCount 映射到 <prefix>.<shard>，
//     保证同一作者的文章永远落到同一个分片队列，由唯一 StatefulSet Worker 顺序消费。
func FeedPushRoutingKey(cfg *config.Config, authorID uint) string {
	if cfg == nil || !cfg.IsFeedSharded() {
		return RoutingKeyFeedPush
	}
	shard := int(authorID % uint(cfg.Feed.ShardCount))
	return FeedShardQueueName(cfg.FeedQueuePrefix(), shard)
}

// DLXTable returns the dead-letter-exchange args for a queue.
// Use this when declaring the same queue in consumer channels to avoid
// PRECONDITION_FAILED errors from mismatched arguments.
func DLXTable(queueName string) amqp.Table {
	return amqp.Table{
		"x-dead-letter-exchange":    ExchangeName + ".dlx",
		"x-dead-letter-routing-key": queueName + ".dead",
	}
}

func declareQueue(ch *amqp.Channel, queueName, routingKey string) error {
	q, err := ch.QueueDeclare(
		queueName, true, false, false, false,
		DLXTable(queueName),
	)
	if err != nil {
		return fmt.Errorf("declare queue %s: %w", queueName, err)
	}
	if err := ch.QueueBind(q.Name, routingKey, ExchangeName, false, nil); err != nil {
		return fmt.Errorf("bind queue %s to %s: %w", queueName, routingKey, err)
	}
	return nil
}

// Publish 发布消息到 RabbitMQ（并发安全 + Confirm 超时保护）
func Publish(routingKey string, body []byte) error {
	publishMu.Lock()
	defer publishMu.Unlock()

	if global.RabbitMQCh == nil || global.RabbitMQConn == nil || global.RabbitMQConn.IsClosed() || publishConfirms == nil {
		return amqp.ErrClosed
	}

	err := global.RabbitMQCh.Publish(
		ExchangeName, routingKey, true, false,
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "application/json",
			Body:         body,
		},
	)
	if err != nil {
		return err
	}
	publishSeq++
	targetSeq := publishSeq

	timer := time.NewTimer(publishConfirmTimeout)
	defer timer.Stop()

	for {
		select {
		case confirmed, ok := <-publishConfirms:
			if !ok {
				return amqp.ErrClosed
			}
			// 跳过因之前超时残留的旧序号确认
			if confirmed.DeliveryTag < targetSeq {
				continue
			}
			if !confirmed.Ack {
				return amqp.ErrClosed
			}
			return nil
		case <-timer.C:
			return errors.New("rabbitmq publish confirm timeout")
		}
	}
}

// PublishWithOutbox 发布消息，失败时自动写入 Outbox 兜底
// 这是所有业务代码应该调用的方法，确保消息不丢失
func PublishWithOutbox(routingKey string, body []byte) {
	err := Publish(routingKey, body)
	if err == nil {
		return
	}

	log.Printf("[MQ] Publish failed for routingKey=%s: %v, falling back to outbox", routingKey, err)

	// 写入 Outbox 表兜底
	if OutboxFallbackFunc != nil {
		if fallbackErr := OutboxFallbackFunc(routingKey, body); fallbackErr != nil {
			log.Printf("[MQ] Outbox fallback also failed for routingKey=%s: %v", routingKey, fallbackErr)
		} else {
			log.Printf("[MQ] Message saved to outbox for routingKey=%s", routingKey)
		}
	}
}
