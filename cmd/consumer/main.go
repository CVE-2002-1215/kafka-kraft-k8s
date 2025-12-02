// Kafka Consumer - KRaft Mode
// Bu uygulama Kafka'dan mesajları okur ve işler.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"time"

	"kafka-kraft-test/pkg/helper"

	"github.com/segmentio/kafka-go"
)

func main() {
	helper.PrintBanner("Consumer")

	// Kafka reader oluştur
	reader := helper.NewKafkaReader()
	defer func() {
		if err := reader.Close(); err != nil {
			fmt.Printf("❌ Reader kapatılırken hata: %v\n", err)
		}
		fmt.Println("🔌 Consumer bağlantısı kapatıldı.")
	}()

	fmt.Println("👂 Mesajlar dinleniyor...")
	fmt.Println("Durdurmak için Ctrl+C tuşlarına basın.\n")

	// Graceful shutdown için context
	ctx, cancel := context.WithCancel(context.Background())

	// Ctrl+C yakalama
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)

	go func() {
		<-sigChan
		fmt.Println("\n\n⏹️  Shutdown sinyali alındı...")
		cancel()
	}()

	messageCount := 0

	for {
		// Context timeout ile mesaj oku
		readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
		msg, err := reader.ReadMessage(readCtx)
		readCancel()

		if err != nil {
			// Context iptal edildiyse çık
			if ctx.Err() != nil {
				fmt.Printf("\n✅ Consumer düzgün şekilde kapatıldı. Toplam %d mesaj işlendi.\n", messageCount)
				return
			}
			// Timeout hatası ise devam et (mesaj yok)
			if err == context.DeadlineExceeded {
				continue
			}
			fmt.Printf("❌ Mesaj okunamadı: %v\n", err)
			continue
		}

		messageCount++
		processMessage(msg, messageCount)
	}
}

func processMessage(msg kafka.Message, count int) {
	fmt.Println("------------------------------------------------------------")
	fmt.Println("📥 Yeni Mesaj Alındı!")
	fmt.Printf("   Topic: %s\n", msg.Topic)
	fmt.Printf("   Partition: %d\n", msg.Partition)
	fmt.Printf("   Offset: %d\n", msg.Offset)
	fmt.Printf("   Key: %s\n", string(msg.Key))
	fmt.Printf("   Timestamp: %s\n", msg.Time.Format("2006-01-02 15:04:05"))

	// JSON'ı parse et ve güzel yazdır
	var event helper.Event
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		fmt.Printf("   📦 Raw Value: %s\n", string(msg.Value))
	} else {
		fmt.Println("   📦 Değer:")
		fmt.Printf("      event_id: %s\n", event.EventID)
		fmt.Printf("      event_type: %s\n", event.EventType)
		fmt.Printf("      user_id: %s\n", event.UserID)
		fmt.Printf("      timestamp: %s\n", event.Timestamp.Format("2006-01-02 15:04:05"))
		fmt.Println("      data:")
		fmt.Printf("         ip_address: %s\n", event.Data.IPAddress)
		fmt.Printf("         user_agent: %s\n", event.Data.UserAgent)
		fmt.Printf("         value: %.2f\n", event.Data.Value)
	}

	// Her 10 mesajda özet yazdır
	if count%10 == 0 {
		fmt.Printf("\n📊 Toplam işlenen mesaj sayısı: %d\n", count)
	}
}
