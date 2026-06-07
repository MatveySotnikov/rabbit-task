package amqpclient

import (
	"log"
	"os"

	amqp "github.com/rabbitmq/amqp091-go"
)

// MustConnect открывает соединение с RabbitMQ или завершает программу при ошибке.
func MustConnect() *amqp.Connection {
	url := os.Getenv("RABBIT_URL")
	if url == "" {
		url = "amqp://guest:guest@localhost:5672/"
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		log.Fatalf("rabbit connect error: %v", err)
	}
	return conn
}
