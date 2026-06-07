package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	amqp "github.com/rabbitmq/amqp091-go" // алиас amqp

	"pz14-task-queue/amqpclient"
	"pz14-task-queue/events"
)

var (
	amqpCh    *amqp.Channel
	queueName string
)

func main() {
	conn := amqpclient.MustConnect()
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("channel error: %v", err)
	}
	defer ch.Close()
	amqpCh = ch

	queueName = os.Getenv("QUEUE_NAME")
	if queueName == "" {
		queueName = "task_jobs"
	}

	if err := declareQueues(ch); err != nil {
		log.Fatalf("declare queues error: %v", err)
	}

	r := mux.NewRouter()
	r.HandleFunc("/v1/jobs/process-task", handleProcessTask).Methods("POST")

	log.Println("HTTP producer started on :8082")
	log.Fatal(http.ListenAndServe(":8082", r))
}

func declareQueues(ch *amqp.Channel) error {
	// Dead Letter Queue
	_, err := ch.QueueDeclare(
		"task_jobs_dlq",
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	// Основная очередь с DLX
	args := amqp.Table{
		"x-dead-letter-exchange":    "", // default exchange
		"x-dead-letter-routing-key": "task_jobs_dlq",
	}
	_, err = ch.QueueDeclare(
		queueName,
		true,
		false,
		false,
		false,
		args,
	)
	return err
}

func handleProcessTask(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TaskID string `json:"task_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "invalid body"})
		return
	}
	if req.TaskID == "" {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "task_id required"})
		return
	}

	job := &events.TaskJob{
		Job:       "process_task",
		TaskID:    req.TaskID,
		Attempt:   1,
		MessageID: uuid.New().String(),
	}

	if err := PublishJob(amqpCh, queueName, job); err != nil {
		log.Printf("ERROR publishing job: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{
			"status": "error",
			"error":  "failed to publish job",
		})
		return
	}

	log.Printf("published job: task_id=%s message_id=%s", job.TaskID, job.MessageID)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"status":  "accepted",
		"task_id": req.TaskID,
	})
}
