package controllers

import (
	"context"
	"encoding/json"
	"exchangeapp/global"
	"exchangeapp/models"
	"exchangeapp/mq"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	amqp "github.com/rabbitmq/amqp091-go"
)

func GetNotifications(ctx *gin.Context) {
	userID := ctx.GetUint("userID")
	page, _ := strconv.Atoi(ctx.DefaultQuery("page", "1"))
	size, _ := strconv.Atoi(ctx.DefaultQuery("size", "20"))
	offset := (page - 1) * size

	var notifications []models.Notification
	var total int64

	global.Db.Model(&models.Notification{}).Where("user_id = ?", userID).Count(&total)
	global.Db.Where("user_id = ?", userID).
		Preload("FromUser").
		Order("created_at DESC").
		Offset(offset).Limit(size).
		Find(&notifications)

	ctx.JSON(http.StatusOK, gin.H{
		"items": notifications,
		"total": total,
	})
}

func MarkNotificationRead(ctx *gin.Context) {
	userID := ctx.GetUint("userID")
	id := ctx.Param("id")

	global.Db.Model(&models.Notification{}).
		Where("id = ? AND user_id = ?", id, userID).
		Update("is_read", true)

	ctx.JSON(http.StatusOK, gin.H{"message": "marked as read"})
}

func GetUnreadCount(ctx *gin.Context) {
	userID := ctx.GetUint("userID")
	var count int64
	global.Db.Model(&models.Notification{}).
		Where("user_id = ? AND is_read = ?", userID, false).
		Count(&count)

	ctx.JSON(http.StatusOK, gin.H{"unread_count": count})
}

// ConsumeNotifications RabbitMQ消费方：异步创建通知（兼容旧入口）
func ConsumeNotifications() {
	ConsumeNotificationsWithContext(context.Background(), nil)
}

// ConsumeNotificationsWithContext 可优雅关闭且支持断线自动重订阅的通知消费者
func ConsumeNotificationsWithContext(ctx context.Context, wg *sync.WaitGroup) {
	if wg != nil {
		defer wg.Done()
	}

	for {
		conn, err := mq.WaitForConnection(ctx)
		if err != nil {
			log.Println("[NotifyConsumer] Stopped cleanly")
			return
		}

		if err := consumeNotificationsOnce(ctx, conn); err != nil {
			log.Printf("[NotifyConsumer] Session ended with error: %v", err)
		}

		if ctx.Err() != nil {
			log.Println("[NotifyConsumer] Stopped cleanly")
			return
		}

		log.Println("[NotifyConsumer] Broker connection lost, waiting for RabbitMQ reconnect...")
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			log.Println("[NotifyConsumer] Stopped cleanly")
			return
		case <-timer.C:
		}
	}
}

func consumeNotificationsOnce(ctx context.Context, conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open channel: %w", err)
	}
	defer ch.Close()

	q, err := ch.QueueDeclare(mq.NotifyQueue, true, false, false, false, mq.DLXTable(mq.NotifyQueue))
	if err != nil {
		return fmt.Errorf("declare queue: %w", err)
	}
	if err := ch.QueueBind(q.Name, mq.RoutingKeyNotify, mq.ExchangeName, false, nil); err != nil {
		return fmt.Errorf("bind queue: %w", err)
	}
	_ = ch.Qos(32, 0, false)

	consumerTag := fmt.Sprintf("notify-consumer-%d", os.Getpid())
	msgs, err := ch.Consume(q.Name, consumerTag, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}
	log.Printf("[NotifyConsumer] Consuming queue=%s tag=%s", q.Name, consumerTag)

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = ch.Cancel(consumerTag, false)
		case <-done:
		}
	}()

	for msg := range msgs {
		var data struct {
			UserID     uint   `json:"user_id"`
			FromUserID uint   `json:"from_user_id"`
			Type       string `json:"type"`
			TargetID   uint   `json:"target_id"`
			Content    string `json:"content"`
		}
		if err := json.Unmarshal(msg.Body, &data); err != nil {
			msg.Ack(false)
			continue
		}

		// 不给自己发通知
		if data.UserID == data.FromUserID {
			msg.Ack(false)
			continue
		}

		notif := models.Notification{
			UserID:     data.UserID,
			FromUserID: data.FromUserID,
			Type:       data.Type,
			TargetID:   data.TargetID,
			Content:    data.Content,
		}
		global.Db.Create(&notif)
		msg.Ack(false)
	}
	return nil
}
