package main

// =====================================================================
// Exactly-Once: ни потерь, ни дублей
// =====================================================================
//
// Каждое сообщение обработано ровно один раз.
// Для финансов, платежей, inventory - где дубль = деньги.
//
// Продюсер:  Idempotent = true (PID + SeqNum, брокер дедуплицирует)
// Консюмер:  ручной коммит + UNIQUE + ON CONFLICT DO NOTHING
//
// Как idempotent producer убирает дубли:
//
//   Producer (PID=7)       Broker (partition 0)
//   ────────────────       ────────────────────
//   send(msg, seq=1) ───→  записал seq=1 ✓
//                    ✗──── ack потерялся
//   retry(msg, seq=1) ──→  seq=1 уже есть → skip ✓
//                          дубля нет
//
// Как ON CONFLICT убирает дубли на консюмере:
//
//   Consumer               DB
//   ────────               ──
//   INSERT payment_id=P1 → записал ✓
//   CRASH! (до коммита)
//   restart → fetch P1
//   INSERT payment_id=P1 → ON CONFLICT DO NOTHING (дубль не вставился)
//   commit offset ✓
//   Результат: платёж обработан ровно один раз.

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

type Payment struct {
	PaymentID string  `json:"payment_id"`
	UserID    string  `json:"user_id"`
	Amount    float64 `json:"amount"`
	Currency  string  `json:"currency"`
}

var db *sql.DB

// =====================================================================
// Продюсер: idempotent — без дублей при retry
// =====================================================================

func newIdempotentProducer(brokers []string) sarama.SyncProducer {
	cfg := sarama.NewConfig()

	// Idempotent: Kafka назначает PID, нумерует сообщения SeqNum,
	// брокер дедуплицирует по (PID, Partition, SeqNum)
	cfg.Producer.Idempotent = true

	// Idempotent требует эти настройки:
	cfg.Producer.RequiredAcks = sarama.WaitForAll // acks=all (обязательно)
	cfg.Net.MaxOpenRequests = 1                   // один запрос за раз (обязательно)

	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true

	// Retry: продюсер ретраит, брокер дедуплицирует
	cfg.Producer.Retry.Max = 5
	cfg.Producer.Retry.Backoff = 100 * time.Millisecond

	producer, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		log.Fatalf("ошибка создания idempotent producer: %v", err)
	}

	return producer
}

// =====================================================================
// Консюмер: ручной коммит + идемпотентная запись
// =====================================================================

type PaymentHandler struct{}

func (h *PaymentHandler) Setup(_ sarama.ConsumerGroupSession) error  { return nil }
func (h *PaymentHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (h *PaymentHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	for msg := range claim.Messages() {
		var payment Payment
		if err := json.Unmarshal(msg.Value, &payment); err != nil {
			log.Printf("битое сообщение: %v", err)
			session.MarkMessage(msg, "")
			session.Commit()
			continue
		}

		// Идемпотентная запись: UNIQUE(payment_id) + ON CONFLICT DO NOTHING
		//
		// Сценарий дубля:
		// 1. INSERT прошёл — платёж записан
		// 2. Приложение упало ДО session.Commit()
		// 3. Рестарт → то же сообщение → INSERT снова
		// 4. ON CONFLICT DO NOTHING → дубль не вставился
		// 5. Коммитим оффсет → идём дальше
		//
		// Результат: платёж обработан ровно один раз.
		err := processPayment(payment)
		if err != nil {
			log.Printf("ошибка обработки платежа %s: %v", payment.PaymentID, err)
			time.Sleep(2 * time.Second)
			return err
		}

		// Коммитим ПОСЛЕ записи в БД
		session.MarkMessage(msg, "")
		session.Commit()
	}
	return nil
}

// CREATE TABLE payments (
//     id         SERIAL PRIMARY KEY,
//     payment_id TEXT NOT NULL UNIQUE,  -- идемпотентность: дубль не вставится
//     user_id    TEXT NOT NULL,
//     amount     DECIMAL(10,2) NOT NULL,
//     currency   TEXT NOT NULL DEFAULT 'USD',
//     status     TEXT NOT NULL DEFAULT 'completed',
//     created_at TIMESTAMP DEFAULT NOW()
// );

func processPayment(p Payment) error {
	result, err := db.Exec(
		`INSERT INTO payments (payment_id, user_id, amount, currency)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (payment_id) DO NOTHING`,
		p.PaymentID, p.UserID, p.Amount, p.Currency,
	)
	if err != nil {
		return fmt.Errorf("ошибка записи платежа: %w", err)
	}

	// Проверяем: вставилось или был дубль
	rows, _ := result.RowsAffected()
	if rows == 0 {
		log.Printf("платёж %s — дубль, пропускаем", p.PaymentID)
	} else {
		log.Printf("платёж %s — записан: %s %.2f %s", p.PaymentID, p.UserID, p.Amount, p.Currency)
	}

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

	// Idempotent producer — без дублей при retry
	producer := newIdempotentProducer(brokers)
	defer producer.Close()

	// Пример отправки платежа
	payment := Payment{PaymentID: "PAY-789", UserID: "USR-123", Amount: 5000.00, Currency: "USD"}
	data, _ := json.Marshal(payment)
	_, _, err = producer.SendMessage(&sarama.ProducerMessage{
		Topic: "payments",
		Key:   sarama.StringEncoder(payment.UserID),
		Value: sarama.ByteEncoder(data),
	})
	if err != nil {
		log.Printf("ошибка отправки: %v", err)
	}

	// Консюмер: ручной коммит + идемпотентная обработка
	cfg := sarama.NewConfig()
	cfg.Consumer.Offsets.AutoCommit.Enable = false           // ВЫКЛЮЧАЕМ автокоммит
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest       // не пропускаем платежи
	cfg.Consumer.Return.Errors = true

	group, err := sarama.NewConsumerGroup(brokers, "payment-processor", cfg)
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
		topic = "payments"
	}

	handler := &PaymentHandler{}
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

// =====================================================================
// Сравнение трёх гарантий
// =====================================================================
//
// │ Гарантия      │ Продюсер          │ Консюмер               │ Потери │ Дубли │
// │───────────────│───────────────────│────────────────────────│───────│──────│
// │ At-most-once  │ acks=0            │ автокоммит до обработки│ да    │ нет  │
// │ At-least-once │ acks=all + retry  │ ручной коммит после    │ нет   │ да   │
// │ Exactly-once  │ Idempotent=true   │ ручной + ON CONFLICT   │ нет   │ нет  │
