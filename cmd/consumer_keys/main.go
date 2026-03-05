package main

import (
	"context"
	"log"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/IBM/sarama"
)

type ConsumerGroupHandler struct{}

func (h ConsumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	log.Printf("Setup: назначены партиции %v", session.Claims())
	return nil
}

func (h ConsumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	log.Println("Cleanup: сессия завершена")
	return nil
}

func (h ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			// Задание 8 — выводим ключ и значение
			log.Printf("Получено → partition=%d, offset=%d, key=%s, value=%s",
				msg.Partition, msg.Offset, string(msg.Key), string(msg.Value))

			// Задание 9 — подтверждаем получение
			session.MarkMessage(msg, "")
			log.Printf("Подтверждено → partition=%d, offset=%d",
				msg.Partition, msg.Offset)

		case <-session.Context().Done():
			return nil
		}
	}
}

func main() {
	config := sarama.NewConfig()
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyRoundRobin(),
	}

	// Задание 10 — автоматический коммит
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second

	brokers := []string{"localhost:9092"}
	topic := "test-topic"
	groupID := "keys-group"

	group, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		log.Fatalf("Ошибка создания consumer group: %v", err)
	}
	defer group.Close()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	handler := ConsumerGroupHandler{}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			if err := group.Consume(ctx, []string{topic}, handler); err != nil {
				log.Printf("Ошибка consume: %v", err)
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	wg.Wait()
	log.Println("Consumer group завершена.")
}
