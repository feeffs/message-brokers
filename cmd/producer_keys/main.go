package main

import (
	"fmt"
	"log"

	"github.com/IBM/sarama"
)

func createTopicIfNotExists(brokers []string, config *sarama.Config, topic string) {
	admin, err := sarama.NewClusterAdmin(brokers, config)
	if err != nil {
		log.Fatalf("Ошибка создания admin клиента: %v", err)
	}
	defer admin.Close()

	err = admin.CreateTopic(topic, &sarama.TopicDetail{
		NumPartitions:     3,
		ReplicationFactor: 1,
	}, false)
	if err != nil {
		if kafkaErr, ok := err.(*sarama.TopicError); ok && kafkaErr.Err == sarama.ErrTopicAlreadyExists {
			log.Println("Топик уже существует, продолжаем")
		} else {
			log.Fatalf("Ошибка создания топика: %v", err)
		}
	} else {
		log.Printf("Топик '%s' успешно создан", topic)
	}
}

func main() {
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Return.Successes = true
	// HashPartitioner — partition = hash(key) % numPartitions
	// одинаковый ключ всегда → одна и та же партиция
	config.Producer.Partitioner = sarama.NewHashPartitioner

	brokers := []string{"localhost:9092"}
	topic := "test-topic"

	createTopicIfNotExists(brokers, config, topic)

	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		log.Fatalf("Ошибка создания продюсера: %v", err)
	}
	defer producer.Close()

	// Симулируем события трёх пользователей
	keys := []string{"user-1", "user-2", "user-3"}

	for i := 1; i <= 10; i++ {
		key := keys[i%len(keys)]
		msg := &sarama.ProducerMessage{
			Topic: topic,
			Key:   sarama.StringEncoder(key),
			Value: sarama.StringEncoder(fmt.Sprintf("Сообщение #%d от %s", i, key)),
		}

		partition, offset, err := producer.SendMessage(msg)
		if err != nil {
			log.Printf("Ошибка отправки: %v", err)
			continue
		}
		log.Printf("Отправлено #%d key=%s → partition=%d, offset=%d", i, key, partition, offset)
	}
}
