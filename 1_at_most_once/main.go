package main

// =====================================================================
// At-Most-Once: отправили и забыли
// =====================================================================
//
// Сообщения могут теряться, дублей не будет.
// Для логов, метрик, аналитики - где потеря допустима.
//
// Продюсер:  acks=0, не ждём подтверждения
// Консюмер:  автокоммит ДО обработки
//
// Как теряется сообщение:
//
//   Producer               Broker
//   ────────               ──────
//   send(msg) ──────→      брокер упал, не записал
//   (не ждём ack)          сообщение потеряно
//   send(next) ─────→      ...
//
//   Consumer               Broker
//   ────────               ──────
//   fetch(msg) ←────────── offset=5
//   autocommit(offset=6)   сохранил offset=6
//   process(msg) ← CRASH!  ...
//   restart → fetch ──────→ offset=6 (msg пропущен, потерян)

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/IBM/sarama"
)

type LogEvent struct {
	Service   string `json:"service"`
	Level     string `json:"level"`
	Message   string `json:"message"`
	Timestamp string `json:"timestamp"`
}

// =====================================================================
// Продюсер: acks=0, fire-and-forget
// =====================================================================

func newFireAndForgetProducer(brokers []string) sarama.AsyncProducer {
	cfg := sarama.NewConfig()

	// Не ждём подтверждения от брокера - максимальная скорость
	cfg.Producer.RequiredAcks = sarama.NoResponse // acks=0

	// Ошибки нас не интересуют - логи не критичны
	cfg.Producer.Return.Errors = false
	cfg.Producer.Return.Successes = false

	// Батчинг: копим и отправляем пачками
	cfg.Producer.Flush.Messages = 100                   // 100 сообщений в батче
	cfg.Producer.Flush.Frequency = 500 * time.Millisecond // или каждые 500ms

	producer, err := sarama.NewAsyncProducer(brokers, cfg)
	if err != nil {
		log.Fatalf("ошибка создания producer: %v", err)
	}

	return producer
}

// =====================================================================
// Консюмер: автокоммит ДО обработки
// =====================================================================

type LogHandler struct{}

func (h *LogHandler) Setup(_ sarama.ConsumerGroupSession) error  { return nil }
func (h *LogHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (h *LogHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	// Автокоммит включён (дефолт).
	// Sarama коммитит оффсет по таймеру каждую секунду.
	// Если упадём после коммита, но до обработки - сообщение потеряно.
	// Для логов это допустимо.
	for msg := range claim.Messages() {
		var event LogEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			continue
		}

		log.Printf("[%s] %s: %s", event.Level, event.Service, event.Message)
		session.MarkMessage(msg, "")
	}
	return nil
}

func main() {
	brokers := []string{"localhost:9092"}

	// --- Продюсер: fire-and-forget ---
	producer := newFireAndForgetProducer(brokers)
	defer producer.Close()

	// Пример отправки лога
	event := LogEvent{
		Service:   "payment-api",
		Level:     "INFO",
		Message:   "user logged in",
		Timestamp: time.Now().Format(time.RFC3339),
	}
	data, _ := json.Marshal(event)
	producer.Input() <- &sarama.ProducerMessage{
		Topic: "app-logs",
		Value: sarama.ByteEncoder(data),
	}
	// Не ждём подтверждения. Отправили и забыли.

	// --- Консюмер: автокоммит ---
	cfg := sarama.NewConfig()
	cfg.Consumer.Offsets.AutoCommit.Enable = true                    // дефолт: true
	cfg.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second       // дефолт: 1s
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest               // логи: только новые
	cfg.Consumer.Return.Errors = true

	group, err := sarama.NewConsumerGroup(brokers, "log-collector", cfg)
	if err != nil {
		log.Fatalf("ошибка создания consumer group: %v", err)
	}
	defer group.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		sigchan := make(chan os.Signal, 1)
		signal.Notify(sigchan, os.Interrupt)
		<-sigchan
		cancel()
	}()

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "app-logs"
	}

	handler := &LogHandler{}
	for {
		err := group.Consume(ctx, []string{topic}, handler)
		if err != nil {
			log.Printf("ошибка consume: %v", err)
		}
		if ctx.Err() != nil {
			return
		}
	}
}
