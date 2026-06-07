package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"pz14-task-queue/events"
	"pz14-task-queue/services/worker/internal/processed"

	amqp "github.com/rabbitmq/amqp091-go"
)

const maxAttempts = 3

func main() {
	rabbitURL := os.Getenv("RABBIT_URL")
	if rabbitURL == "" {
		rabbitURL = "amqp://guest:guest@localhost:5672/"
	}
	queueName := os.Getenv("QUEUE_NAME")
	if queueName == "" {
		queueName = "task_jobs"
	}

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		log.Fatalf("rabbit connect error: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("channel error: %v", err)
	}
	defer ch.Close()

	// Объявляем DLQ
	_, err = ch.QueueDeclare(
		"task_jobs_dlq",
		true, false, false, false, nil,
	)
	if err != nil {
		log.Fatalf("declare dlq error: %v", err)
	}

	// Основная очередь с аргументами DLX
	args := amqp.Table{
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": "task_jobs_dlq",
	}
	_, err = ch.QueueDeclare(
		queueName,
		true, false, false, false, args,
	)
	if err != nil {
		log.Fatalf("declare main queue error: %v", err)
	}

	// Prefetch = 1
	if err := ch.Qos(1, 0, false); err != nil {
		log.Fatalf("qos error: %v", err)
	}

	msgs, err := ch.Consume(
		queueName,
		"",
		false, // ручное подтверждение
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatalf("consume error: %v", err)
	}

	processedStore := processed.NewStore()

	log.Println("Worker started, waiting for jobs...")

	for d := range msgs {
		var job events.TaskJob
		if err := json.Unmarshal(d.Body, &job); err != nil {
			log.Printf("bad message: %v", err)
			_ = d.Nack(false, false)
			continue
		}

		log.Printf("received: attempt=%d task_id=%s message_id=%s",
			job.Attempt, job.TaskID, job.MessageID)

		// Идемпотентность: если сообщение уже обработано, просто ack
		if processedStore.Exists(job.MessageID) {
			log.Printf("duplicate message %s, acking", job.MessageID)
			_ = d.Ack(false)
			continue
		}

		// Имитация обработки
		err := processTask(job)
		if err != nil {
			log.Printf("processing error: %v", err)
			job.Attempt++
			if job.Attempt <= maxAttempts {
				log.Printf("retrying attempt %d/%d", job.Attempt, maxAttempts)
				if pubErr := publishJob(ch, queueName, &job); pubErr != nil {
					log.Printf("retry publish error: %v", pubErr)
				}
				_ = d.Ack(false) // исходное сообщение удаляем
				continue
			}
			// Лимит попыток исчерпан → отправляем в DLQ
			log.Printf("max attempts reached, sending to DLQ")
			if pubErr := publishJob(ch, "task_jobs_dlq", &job); pubErr != nil {
				log.Printf("dlq publish error: %v", pubErr)
			}
			_ = d.Ack(false)
			continue
		}

		// Успешная обработка
		processedStore.MarkDone(job.MessageID)
		log.Printf("job processed successfully: %s", job.MessageID)
		_ = d.Ack(false)
	}
}

func processTask(job events.TaskJob) error {
	time.Sleep(2 * time.Second) // имитация длительной работы

	// Искусственная ошибка для task_id == "t_fail"
	if job.TaskID == "t_fail" {
		return fmt.Errorf("simulated processing error for task %s", job.TaskID)
	}
	return nil
}

func publishJob(ch *amqp.Channel, queue string, job *events.TaskJob) error {
	body, err := json.Marshal(job)
	if err != nil {
		return err
	}
	return ch.Publish(
		"",
		queue,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
}
