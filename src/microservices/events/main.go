package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

var config EventsConfig
var writer *kafka.Writer

const (
	TopicMovieEvents   = "movie-events"
	TopicUserEvents    = "user-events"
	TopicPaymentEvents = "payment-events"
	GroupEventsService = "events-service"
)

func main() {
	loadConfig()
	initWriter()
	defer writer.Close()
	go consumeMovie()
	go consumePayment()
	go consumeUser()
	http.HandleFunc("/api/events/movie", handleMovie)
	http.HandleFunc("/api/events/payment", handlePayment)
	http.HandleFunc("/api/events/user", handleUser)
	http.HandleFunc("/api/events/health", handleHealth)
	log.Fatal(http.ListenAndServe(":"+config.Port, nil))
}

func loadConfig() {
	config.Port = os.Getenv("PORT")
	config.KafkaBroker = os.Getenv("KAFKA_BROKERS")
}

func initWriter() {
	writer = &kafka.Writer{
		Addr:     kafka.TCP(config.KafkaBroker),
		Balancer: &kafka.RoundRobin{},
	}
}

func consumeMovie() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{config.KafkaBroker},
		Topic:   TopicMovieEvents,
		GroupID: GroupEventsService,
	})
	defer reader.Close()
	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Print(err)
			continue
		}
		log.Printf("Message on %s: %s\n", msg.Topic, string(msg.Value))
	}
}

func consumePayment() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{config.KafkaBroker},
		Topic:   TopicPaymentEvents,
		GroupID: GroupEventsService,
	})
	defer reader.Close()
	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Print(err)
			continue
		}
		log.Printf("Message on %s: %s\n", msg.Topic, string(msg.Value))
	}
}

func consumeUser() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{config.KafkaBroker},
		Topic:   TopicUserEvents,
		GroupID: GroupEventsService,
	})
	defer reader.Close()
	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Print(err)
			continue
		}
		log.Printf("Message on %s: %s\n", msg.Topic, string(msg.Value))
	}
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"status": true})
}

func handleMovie(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "cant read body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	msg, err := publishEvent(r.Context(), TopicMovieEvents, body)
	if err != nil {
		log.Printf("publish failed: %v", err)
		http.Error(w, "publish failed", http.StatusInternalServerError)
		return
	}

	response := EventResponse{
		Status:    "success",
		Partition: int32(msg.Partition),
		Offset:    msg.Offset,
		Event: Event{
			ID:        fmt.Sprintf("movie-%d", time.Now().UnixNano()),
			Type:      "movie",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
			Payload:   body,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(response)
}

func handlePayment(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "cant read body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	msg, err := publishEvent(r.Context(), TopicPaymentEvents, body)
	if err != nil {
		log.Printf("publish failed: %v", err)
		http.Error(w, "publish failed", http.StatusInternalServerError)
		return
	}

	response := EventResponse{
		Status:    "success",
		Partition: int32(msg.Partition),
		Offset:    msg.Offset,
		Event: Event{
			ID:        fmt.Sprintf("payment-%d", time.Now().UnixNano()),
			Type:      "payment",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
			Payload:   body,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(response)
}

func handleUser(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "cant read body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	msg, err := publishEvent(r.Context(), TopicUserEvents, body)
	if err != nil {
		log.Printf("publish failed: %v", err)
		http.Error(w, "publish failed", http.StatusInternalServerError)
		return
	}

	response := EventResponse{
		Status:    "success",
		Partition: int32(msg.Partition),
		Offset:    msg.Offset,
		Event: Event{
			ID:        fmt.Sprintf("user-%d", time.Now().UnixNano()),
			Type:      "user",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
			Payload:   body,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(response)
}

func publishEvent(ctx context.Context, topic string, body []byte) (*kafka.Message, error) {
	msg := kafka.Message{
		Topic: topic,
		Value: body,
	}
	if err := writer.WriteMessages(ctx, msg); err != nil {
		return nil, err
	}
	return &msg, nil
}
