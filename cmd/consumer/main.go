package main

import (
	"context"
	"log"
	"os/signal"
	"sync"
	"syscall"

	"github.com/IBM/sarama"
)

type ConsumerGroupHandler struct{}

// Setup вызывается перед началом consume в каждой сессии
func (h ConsumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	log.Printf("Setup: назначены партиции %v", session.Claims())
	return nil
}

// Cleanup вызывается после окончания сессии
func (h ConsumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	log.Println("Cleanup: сессия завершена")
	return nil
}

// ConsumeClaim — основной цикл чтения сообщений из одной партиции
func (h ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				log.Println("Канал сообщений закрыт")
				return nil
			}
			log.Printf("Получено → partition=%d, offset=%d, value=%s",
				msg.Partition, msg.Offset, string(msg.Value))
			// Помечаем сообщение как обработанное — Kafka запомнит offset
			session.MarkMessage(msg, "")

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

	brokers := []string{"localhost:9092"}
	topic := "test-topic"
	groupID := "test-group"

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
