package services

import (
	"context"
	"time"

	"github.com/docker/docker/daemon/logger"
)

// services/api/main.go
func main() {
	// ...
	go func() {
		<-quit
		logger.Info("shutting down...")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		// Останавливаем HTTP сервер
		server.Shutdown(ctx)

		// Закрываем продюсера Kafka (дожидаемся отправки всех сообщений)
		producer.Close()

		// Закрываем соединение с БД
		db.Close()
	}()
}
