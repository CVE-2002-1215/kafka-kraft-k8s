// Package helper provides common Kafka configuration and utilities
// for producer and consumer applications.
package helper

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

// Config holds Kafka configuration
type Config struct {
	Broker        string
	TopicName     string
	ConsumerGroup string
	NumPartitions int
	Replication   int
}

// GetConfig returns configuration from environment variables or defaults
func GetConfig() Config {
	return Config{
		Broker:        getEnv("KAFKA_BROKER", "localhost:9094"),
		TopicName:     getEnv("KAFKA_TOPIC", "test-topic"),
		ConsumerGroup: getEnv("KAFKA_CONSUMER_GROUP", "test-consumer-group"),
		NumPartitions: getEnvInt("KAFKA_NUM_PARTITIONS", 3),
		Replication:   getEnvInt("KAFKA_REPLICATION", 1),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if i, err := strconv.Atoi(value); err == nil {
			return i
		}
	}
	return defaultValue
}

// Event represents a sample event message
type Event struct {
	EventID   string    `json:"event_id"`
	EventType string    `json:"event_type"`
	UserID    string    `json:"user_id"`
	Timestamp time.Time `json:"timestamp"`
	Data      EventData `json:"data"`
}

// EventData contains additional event information
type EventData struct {
	IPAddress string  `json:"ip_address"`
	UserAgent string  `json:"user_agent"`
	Value     float64 `json:"value"`
}

// EventTypes available event types
var EventTypes = []string{"user_login", "user_logout", "page_view", "purchase", "add_to_cart"}

// Users sample user IDs
var Users = []string{"user_001", "user_002", "user_003", "user_004", "user_005"}

// GenerateEvent creates a random sample event
func GenerateEvent() Event {
	return Event{
		EventID:   fmt.Sprintf("evt_%d", rand.Intn(90000)+10000),
		EventType: EventTypes[rand.Intn(len(EventTypes))],
		UserID:    Users[rand.Intn(len(Users))],
		Timestamp: time.Now(),
		Data: EventData{
			IPAddress: fmt.Sprintf("192.168.%d.%d", rand.Intn(255)+1, rand.Intn(255)+1),
			UserAgent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
			Value:     float64(rand.Intn(49000)+1000) / 100.0,
		},
	}
}

// NewKafkaWriter creates a new Kafka writer (producer)
func NewKafkaWriter() *kafka.Writer {
	cfg := GetConfig()
	return &kafka.Writer{
		Addr:         kafka.TCP(cfg.Broker),
		Topic:        cfg.TopicName,
		Balancer:     &kafka.LeastBytes{},
		BatchSize:    1,
		BatchTimeout: 10 * time.Millisecond,
		WriteTimeout: 10 * time.Second,
		RequiredAcks: kafka.RequireAll,
	}
}

// NewKafkaReader creates a new Kafka reader (consumer)
func NewKafkaReader() *kafka.Reader {
	cfg := GetConfig()
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{cfg.Broker},
		Topic:          cfg.TopicName,
		GroupID:        cfg.ConsumerGroup,
		MinBytes:       1,
		MaxBytes:       10e6, // 10MB
		MaxWait:        1 * time.Second,
		StartOffset:    kafka.FirstOffset,
		CommitInterval: 1 * time.Second,
	})
}

// EnsureTopicExists creates the topic if it doesn't exist
func EnsureTopicExists(ctx context.Context) error {
	cfg := GetConfig()
	conn, err := kafka.DialLeader(ctx, "tcp", cfg.Broker, cfg.TopicName, 0)
	if err != nil {
		// Topic might not exist, try to create it
		return CreateTopic(ctx)
	}
	defer conn.Close()
	return nil
}

// CreateTopic creates a new Kafka topic
func CreateTopic(ctx context.Context) error {
	cfg := GetConfig()
	conn, err := kafka.Dial("tcp", cfg.Broker)
	if err != nil {
		return fmt.Errorf("failed to dial kafka: %w", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("failed to get controller: %w", err)
	}

	controllerConn, err := kafka.Dial("tcp", fmt.Sprintf("%s:%d", controller.Host, controller.Port))
	if err != nil {
		return fmt.Errorf("failed to dial controller: %w", err)
	}
	defer controllerConn.Close()

	topicConfigs := []kafka.TopicConfig{
		{
			Topic:             cfg.TopicName,
			NumPartitions:     cfg.NumPartitions,
			ReplicationFactor: cfg.Replication,
		},
	}

	err = controllerConn.CreateTopics(topicConfigs...)
	if err != nil {
		return fmt.Errorf("failed to create topic: %w", err)
	}

	return nil
}

// PrintBanner prints a startup banner
func PrintBanner(appName string) {
	cfg := GetConfig()
	fmt.Println("============================================================")
	fmt.Printf("🚀 Kafka %s (KRaft Mode) Başlatılıyor...\n", appName)
	fmt.Println("============================================================")
	fmt.Printf("   📍 Broker: %s\n", cfg.Broker)
	fmt.Printf("   📍 Topic: %s\n", cfg.TopicName)
	if appName == "Consumer" {
		fmt.Printf("   📍 Consumer Group: %s\n", cfg.ConsumerGroup)
	}
	fmt.Println()
}

func init() {
	rand.Seed(time.Now().UnixNano())
}
