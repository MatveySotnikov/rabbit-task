package main

import (
	"context"
	"encoding/json"

	"pz14-task-queue/events"

	amqp "github.com/rabbitmq/amqp091-go"
)

// PublishJob отправляет задачу в указанную очередь.
func PublishJob(ch *amqp.Channel, queue string, job *events.TaskJob) error {
	body, err := json.Marshal(job)
	if err != nil {
		return err
	}
	return ch.PublishWithContext(
		context.Background(),
		"",    // exchange
		queue, // routing key
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
}
