package main

// =====================================================================
// Kafka Transactions: exactly-once для топик → топик
// =====================================================================
//
// Читаем из топика А, обрабатываем, пишем в топик Б.
// Запись в Б и коммит оффсета в А — атомарно.
// Либо всё, либо ничего.
//
// ВАЖНО: sarama (IBM/sarama) НЕ поддерживает Kafka Transactions.
// Этот пример на confluent-kafka-go — обёртка над librdkafka (C).
//
// Установка:
//   go get github.com/confluentinc/confluent-kafka-go/v2/kafka
//
// На macOS:
//   brew install librdkafka
//
// Сценарий: enrichment pipeline
//
//   Топик "raw-orders"          Топик "enriched-orders"
//   ─────────────────          ──────────────────────
//   {order_id, user_id}  →→→   {order_id, user_id, user_name, user_email}
//
//   Консюмер читает сырой заказ, обогащает данными пользователя,
//   пишет в выходной топик. Без транзакций при крэше —
//   дубль в enriched-orders.
//
// Как работает транзакция:
//
//   Consumer              Transaction Coordinator          Broker
//   ────────              ───────────────────────          ──────
//   BeginTransaction() ─→ открыл транзакцию (txn_id)
//   Produce(topicB) ────→                                  записал (uncommitted)
//   SendOffsets(topicA) → запомнил оффсет
//   CommitTransaction() → commit маркер                    пометил committed
//                                                          ↓
//   Consumer topicB      ←──────────────────────────────── видит сообщение
//   (isolation=read_committed)                             (только после commit)
//
//   Если CRASH до CommitTransaction:
//   - Запись в topicB → aborted, консюмер topicB её не увидит
//   - Оффсет в topicA → не сдвинулся
//   - При рестарте → читаем из topicA заново → транзакция заново
//   - Дубля нет.

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type RawOrder struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  float64 `json:"amount"`
}

type EnrichedOrder struct {
	OrderID   string  `json:"order_id"`
	UserID    string  `json:"user_id"`
	UserName  string  `json:"user_name"`
	UserEmail string  `json:"user_email"`
	Amount    float64 `json:"amount"`
}

func main() {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}

	inputTopic := "raw-orders"
	outputTopic := "enriched-orders"
	groupID := "order-enrichment"

	// В Kubernetes используем имя пода как уникальный стабильный ID инстанса.
	// StatefulSet гарантирует: order-enrichment-0, order-enrichment-1, ...
	// При рестарте пода имя не меняется → transactional.id тот же → zombie fencing работает.
	//
	// Deployment: MY_POD_NAME = order-enrichment-7d6f8b9c4-xk2pq (случайный суффикс)
	// StatefulSet: MY_POD_NAME = order-enrichment-0 (стабильный)
	//
	// Для транзакций нужен StatefulSet — только он даёт стабильные имена.
	podName := os.Getenv("MY_POD_NAME") // fieldRef: metadata.name в pod spec
	if podName == "" {
		podName = "local-0" // локальная разработка
	}
	transactionalID := "order-enrichment-txn-" + podName

	// =====================================================================
	// Transactional Producer
	// =====================================================================
	// transactional.id — ID этого инстанса продюсера (не конкретной транзакции).
	// Kafka использует его для zombie fencing: если старый инстанс завис и поднялся
	// новый с тем же ID — брокер убивает старый.
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": brokers,
		"transactional.id":  transactionalID, // уникален на инстанс, стабилен при рестарте
		"acks":              "all",
		"enable.idempotence": true, // обязательно для транзакций
	})
	if err != nil {
		log.Fatalf("ошибка создания producer: %v", err)
	}
	defer producer.Close()

	// InitTransactions — регистрирует transactional.id на брокере.
	// Вызывается один раз при старте.
	err = producer.InitTransactions(nil)
	if err != nil {
		log.Fatalf("ошибка InitTransactions: %v", err)
	}

	// =====================================================================
	// Consumer (read_committed)
	// =====================================================================
	// isolation.level = read_committed:
	// Консюмер выходного топика видит ТОЛЬКО закоммиченные транзакции.
	// Если транзакция aborted — сообщения невидимы.
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  brokers,
		"group.id":           groupID,
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": false, // оффсеты коммитим через транзакцию
		"isolation.level":    "read_committed",
	})
	if err != nil {
		log.Fatalf("ошибка создания consumer: %v", err)
	}
	defer consumer.Close()

	err = consumer.Subscribe(inputTopic, nil)
	if err != nil {
		log.Fatalf("ошибка подписки: %v", err)
	}

	// Graceful shutdown
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, os.Interrupt)

	log.Printf("запуск: %s → %s", inputTopic, outputTopic)

	for {
		select {
		case <-sigchan:
			log.Println("завершаемся...")
			return
		default:
		}

		// Читаем сообщение
		ev := consumer.Poll(100)
		if ev == nil {
			continue
		}

		msg, ok := ev.(*kafka.Message)
		if !ok {
			continue
		}

		// Десериализуем
		var raw RawOrder
		if err := json.Unmarshal(msg.Value, &raw); err != nil {
			log.Printf("битое сообщение: %v", err)
			continue
		}

		// Обогащаем (в реальности — запрос в user service)
		enriched := EnrichedOrder{
			OrderID:   raw.OrderID,
			UserID:    raw.UserID,
			UserName:  fmt.Sprintf("User_%s", raw.UserID),
			UserEmail: fmt.Sprintf("%s@example.com", raw.UserID),
			Amount:    raw.Amount,
		}
		enrichedData, _ := json.Marshal(enriched)

		// =============================================================
		// ТРАНЗАКЦИЯ: запись в выходной топик + коммит оффсета
		// =============================================================
		err = producer.BeginTransaction()
		if err != nil {
			log.Fatalf("ошибка BeginTransaction: %v", err)
		}

		// 1. Пишем в выходной топик (внутри транзакции, ещё не видно консюмерам)
		err = producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{
				Topic:     &outputTopic,
				Partition: kafka.PartitionAny,
			},
			Key:   msg.Key,
			Value: enrichedData,
		}, nil)
		if err != nil {
			producer.AbortTransaction(nil)
			log.Printf("ошибка Produce: %v, abort", err)
			continue
		}

		// 2. Коммитим оффсет входного топика (внутри той же транзакции)
		consumerMeta, err := consumer.GetConsumerGroupMetadata()
		if err != nil {
			producer.AbortTransaction(nil)
			log.Printf("ошибка GetConsumerGroupMetadata: %v, abort", err)
			continue
		}

		offsets := []kafka.TopicPartition{
			{
				Topic:     msg.TopicPartition.Topic,
				Partition: msg.TopicPartition.Partition,
				Offset:    msg.TopicPartition.Offset + 1, // следующий оффсет
			},
		}

		err = producer.SendOffsetsToTransaction(nil, offsets, consumerMeta)
		if err != nil {
			producer.AbortTransaction(nil)
			log.Printf("ошибка SendOffsetsToTransaction: %v, abort", err)
			continue
		}

		// 3. Коммитим транзакцию — атомарно: и запись, и оффсет
		err = producer.CommitTransaction(nil)
		if err != nil {
			producer.AbortTransaction(nil)
			log.Printf("ошибка CommitTransaction: %v, abort", err)
			continue
		}

		log.Printf("заказ %s обогащён и записан (транзакция)", raw.OrderID)
	}
}

// =====================================================================
// Итого
// =====================================================================
//
// Kafka Transactions = exactly-once для топик → топик:
//   BeginTransaction()
//   ├── Produce(outputTopic, enrichedData)
//   ├── SendOffsetsToTransaction(inputTopic, offset)
//   └── CommitTransaction()  ← атомарно
//
// Если crash до CommitTransaction:
//   - Запись в outputTopic → aborted (невидима)
//   - Оффсет inputTopic → не сдвинулся
//   - Рестарт → читаем снова → транзакция заново → дубля нет
//
// Ограничения:
// - Работает только внутри Kafka (топик → топик)
// - Для топик → БД не подходит — используй ON CONFLICT DO NOTHING
// - sarama не поддерживает — нужна confluent-kafka-go
// - transactional.id должен быть стабильным (не меняться при рестарте)
