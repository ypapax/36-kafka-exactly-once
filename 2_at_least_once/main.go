package main

// =====================================================================
// At-Least-Once: не теряем, но дублируем
// =====================================================================
//
// Сообщения не теряются, но могут приходить повторно.
// Для заказов, заявок, платежей - где потеря недопустима.
//
// Продюсер:  acks=all + retry
// Консюмер:  ручной коммит ПОСЛЕ обработки
//
// Откуда берётся дубль:
//
//   Producer               Broker
//   ────────               ──────
//   send(msg) ──────→      записал ✓
//             ✗──────      ack потерялся (сеть)
//   retry(msg) ─────→      записал ЕЩЁ РАЗ ✓
//                          два одинаковых сообщения
//
//   Consumer               Broker
//   ────────               ──────
//   fetch(msg) ←────────── offset=5
//   process(msg) ✓         записали в БД
//   commit(offset=6) ← CRASH! не успел
//   restart → fetch ──────→ offset=5 (то же сообщение снова)
//                           обработаем второй раз → дубль

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/IBM/sarama"
	_ "github.com/lib/pq"
)

type Order struct {
	OrderID    string  `json:"order_id"`
	CustomerID string  `json:"customer_id"`
	Amount     float64 `json:"amount"`
	Item       string  `json:"item"`
}

var db *sql.DB

// =====================================================================
// Продюсер: acks=all + retry
// =====================================================================

func newReliableProducer(brokers []string) sarama.SyncProducer {
	cfg := sarama.NewConfig()

	// Ждём подтверждения от ВСЕХ реплик
	cfg.Producer.RequiredAcks = sarama.WaitForAll // acks=all

	// Ретраим при ошибке - сообщение не потеряется
	cfg.Producer.Retry.Max = 5
	cfg.Producer.Retry.Backoff = 100 * time.Millisecond

	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true

	producer, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		log.Fatalf("ошибка создания producer: %v", err)
	}

	return producer
}

// =====================================================================
// Консюмер: ручной коммит после записи в БД
// =====================================================================

type OrderHandler struct{}

func (h *OrderHandler) Setup(_ sarama.ConsumerGroupSession) error  { return nil }
func (h *OrderHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (h *OrderHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	for msg := range claim.Messages() {
		var order Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("битое сообщение: %v", err)
			session.MarkMessage(msg, "")
			session.Commit()
			continue
		}

		// Пишем в БД
		err := saveOrder(order)
		if err != nil {
			log.Printf("ошибка записи заказа %s: %v", order.OrderID, err)
			time.Sleep(2 * time.Second)
			return err // не коммитим → перечитаем
		}

		// Коммитим ПОСЛЕ успешной записи
		// Если упадём между записью и коммитом — перечитаем и запишем дубль
		session.MarkMessage(msg, "")
		session.Commit()
	}
	return nil
}

// CREATE TABLE orders (
//     id          SERIAL PRIMARY KEY,
//     order_id    TEXT NOT NULL,       -- БЕЗ UNIQUE: дубли возможны!
//     customer_id TEXT NOT NULL,
//     amount      DECIMAL(10,2) NOT NULL,
//     item        TEXT NOT NULL,
//     created_at  TIMESTAMP DEFAULT NOW()
// );
//
// При at-least-once без идемпотентности — дубли записываются в БД.
// Два одинаковых заказа в таблице.

func saveOrder(order Order) error {
	_, err := db.Exec(
		`INSERT INTO orders (order_id, customer_id, amount, item)
		 VALUES ($1, $2, $3, $4)`,
		order.OrderID, order.CustomerID, order.Amount, order.Item,
	)
	if err != nil {
		return fmt.Errorf("ошибка записи заказа: %w", err)
	}

	log.Printf("заказ %s записан", order.OrderID)
	return nil
}

func main() {
	var err error
	db, err = sql.Open("postgres", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatalf("ошибка подключения к БД: %v", err)
	}
	defer db.Close()

	brokers := []string{"localhost:9092"}

	// Продюсер: acks=all + retry
	producer := newReliableProducer(brokers)
	defer producer.Close()

	// Пример отправки заказа
	order := Order{OrderID: "ORD-123", CustomerID: "USR-456", Amount: 99.90, Item: "пицца"}
	data, _ := json.Marshal(order)
	_, _, err = producer.SendMessage(&sarama.ProducerMessage{
		Topic: "orders",
		Key:   sarama.StringEncoder(order.CustomerID),
		Value: sarama.ByteEncoder(data),
	})
	if err != nil {
		log.Printf("ошибка отправки: %v", err)
	}

	// Консюмер: ручной коммит
	cfg := sarama.NewConfig()
	cfg.Consumer.Offsets.AutoCommit.Enable = false           // ВЫКЛЮЧАЕМ автокоммит
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest       // не пропускаем заказы
	cfg.Consumer.Return.Errors = true

	group, err := sarama.NewConsumerGroup(brokers, "order-processor", cfg)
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
		topic = "orders"
	}

	handler := &OrderHandler{}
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
