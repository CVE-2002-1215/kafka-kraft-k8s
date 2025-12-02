// Kafka Producer - KRaft Mode
// Bu uygulama Kafka'ya örnek mesajlar gönderir.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"kafka-kraft-test/pkg/helper"

	"github.com/segmentio/kafka-go"
)

func main() {
	helper.PrintBanner("Producer")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Graceful shutdown için sinyal dinle
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Topic'in var olduğundan emin ol
	fmt.Println("📋 Topic kontrol ediliyor...")
	if err := helper.EnsureTopicExists(ctx); err != nil {
		fmt.Printf("⚠️  Topic kontrolü başarısız (devam ediliyor): %v\n", err)
	}

	// Kafka writer oluştur
	writer := helper.NewKafkaWriter()
	defer func() {
		if err := writer.Close(); err != nil {
			fmt.Printf("❌ Writer kapatılırken hata: %v\n", err)
		}
		fmt.Println("🔌 Producer bağlantısı kapatıldı.")
	}()

	cfg := helper.GetConfig()
	fmt.Printf("\n📨 Topic '%s' üzerine mesaj gönderiliyor...\n", cfg.TopicName)
	fmt.Println("Durdurmak için Ctrl+C tuşlarına basın.\n")

	messageCount := 0
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-sigChan:
			fmt.Printf("\n\n⏹️  Producer durduruldu. Toplam %d mesaj gönderildi.\n", messageCount)
			return

		case <-ticker.C:
			event := helper.GenerateEvent()

			// Event'i JSON'a dönüştür
			value, err := json.Marshal(event)
			if err != nil {
				fmt.Printf("❌ JSON marshal hatası: %v\n", err)
				continue
			}

			// Mesajı gönder
			msg := kafka.Message{
				Key:   []byte(event.UserID),
				Value: value,
			}

			err = writer.WriteMessages(ctx, msg)
			if err != nil {
				fmt.Printf("❌ Mesaj gönderilemedi: %v\n", err)
				continue
			}

			messageCount++
			fmt.Printf("📤 Mesaj gönderildi -> Key: %s, EventType: %s, EventID: %s\n",
				event.UserID, event.EventType, event.EventID)

			// Her 10 mesajda özet yazdır
			if messageCount%10 == 0 {
				fmt.Printf("\n📊 Toplam gönderilen mesaj sayısı: %d\n\n", messageCount)
			}
		}
	}
}

