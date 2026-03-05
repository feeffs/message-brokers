package main

import (
	"fmt"
	"log"

	"github.com/IBM/sarama"
)

func createTopicIfNotExists(brokers []string, config *sarama.Config, topic string, numPartitions int32) {
	admin, err := sarama.NewClusterAdmin(brokers, config)
	if err != nil {
		log.Fatalf("Ошибка создания admin клиента: %v", err)
	}
	defer admin.Close()

	err = admin.CreateTopic(topic, &sarama.TopicDetail{
		NumPartitions:     numPartitions,
		ReplicationFactor: 1,
	}, false)
	if err != nil {
		if kafkaErr, ok := err.(*sarama.TopicError); ok && kafkaErr.Err == sarama.ErrTopicAlreadyExists {
			log.Println("Топик уже существует, продолжаем")
		} else {
			log.Fatalf("Ошибка создания топика: %v", err)
		}
	} else {
		log.Printf("Топик '%s' успешно создан с %d партициями", topic, numPartitions)
	}
}

func main() {
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Return.Successes = true
	// ManualPartitioner — используем partition указанный в сообщении напрямую
	config.Producer.Partitioner = sarama.NewManualPartitioner

	brokers := []string{"localhost:9092"}
	topic := "test-topic"

	createTopicIfNotExists(brokers, config, topic, 3)

	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		log.Fatalf("Ошибка создания продюсера: %v", err)
	}
	defer producer.Close()

	// Отправляем по одному сообщению в каждую партицию явно
	for i := int32(0); i < 10; i++ {
		partition := i % 3 // 0,1,2,0,1,2,0,1,2,0
		msg := &sarama.ProducerMessage{
			Topic:     topic,
			Partition: partition,
			Value:     sarama.StringEncoder(fmt.Sprintf("Сообщение #%d для партиции %d", i+1, partition)),
		}

		part, offset, err := producer.SendMessage(msg)
		if err != nil {
			log.Printf("Ошибка отправки сообщения #%d: %v", i+1, err)
			continue
		}
		log.Printf("Отправлено #%d → partition=%d, offset=%d", i+1, part, offset)
	}
}
