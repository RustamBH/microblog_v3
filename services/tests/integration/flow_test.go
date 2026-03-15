//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestEventProcessingFlow(t *testing.T) {
	ctx := context.Background()

	// 1. Запускаем Postgres
	pgReq := testcontainers.ContainerRequest{
		Image:        "postgres:15-alpine",
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_USER":     "postgres",
			"POSTGRES_PASSWORD": "postgres",
			"POSTGRES_DB":       "test",
		},
		WaitingFor: wait.ForLog("database system is ready to accept connections"),
	}
	pg, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: pgReq,
		Started:          true,
	})
	require.NoError(t, err)
	defer pg.Terminate(ctx)

	pgHost, _ := pg.Host(ctx)
	pgPort, _ := pg.MappedPort(ctx, "5432")
	pgDSN := fmt.Sprintf("postgres://postgres:postgres@%s:%s/test?sslmode=disable", pgHost, pgPort.Port())

	// 2. Запускаем Redpanda
	rpReq := testcontainers.ContainerRequest{
		Image: "docker.redpanda.com/redpandadata/redpanda:v23.2.18",
		Cmd: []string{
			"redpanda", "start",
			"--smp", "1",
			"--overprovisioned",
			"--node-id", "0",
			"--kafka-addr", "PLAINTEXT://0.0.0.0:9092",
			"--advertise-kafka-addr", "PLAINTEXT://localhost:9092",
		},
		ExposedPorts: []string{"9092/tcp"},
		WaitingFor:   wait.ForLog("Successfully started Redpanda!"),
	}
	rp, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: rpReq,
		Started:          true,
	})
	require.NoError(t, err)
	defer rp.Terminate(ctx)

	rpHost, _ := rp.Host(ctx)
	rpPort, _ := rp.MappedPort(ctx, "9092")
	kafkaBroker := fmt.Sprintf("%s:%s", rpHost, rpPort.Port())

	// 3. Применяем миграции к БД engagement (можно через goose или выполнить SQL)
	// (опустим для краткости)

	// 4. Запускаем продюсера (имитация api)
	producer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{kafkaBroker},
		Topic:   "microblog_events",
	})
	defer producer.Close()

	// 5. Создаём тестовое событие PostLiked
	eventID := uuid.New().String()
	payload := map[string]interface{}{
		"post_id": "post-123",
		"user_id": "user-456",
	}
	payloadBytes, _ := json.Marshal(payload)
	event := map[string]interface{}{
		"event_id":    eventID,
		"event_type":  "PostLiked",
		"occurred_at": time.Now(),
		"producer":    "test",
		"payload":     json.RawMessage(payloadBytes),
	}
	eventBytes, _ := json.Marshal(event)

	err = producer.WriteMessages(ctx, kafka.Message{
		Key:   []byte("post-123"),
		Value: eventBytes,
	})
	require.NoError(t, err)

	// 6. Запускаем консюмер в отдельной горутине (можно встроить в тест)
	consumer := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{kafkaBroker},
		Topic:   "microblog_events",
		GroupID: "test-group",
	})
	defer consumer.Close()

	// Ждём, пока консюмер прочитает сообщение (в реальности надо подождать и проверить агрегат)
	time.Sleep(2 * time.Second)

	// 7. Проверяем, что агрегат обновился (здесь надо подключиться к БД engagement)
	// ...
}
