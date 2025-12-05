package main

import (
	"log"

	"taller_rabbit/internal/sushi"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	// 1. Connect
	conn, ch := sushi.Connect()
	defer conn.Close()
	defer ch.Close()

	// 2. Publish Expel Event
	log.Println(" [Manager] Expelling all customers!")
	err := ch.Publish(
		sushi.ExchangeName, // exchange
		"",                 // routing key
		false,              // mandatory
		false,              // immediate
		amqp.Publishing{
			ContentType: "text/plain",
			Body:        []byte(sushi.EventManagerExpel),
		})
	if err != nil {
		log.Printf("Failed to publish Expel event: %s", err)
	}

	// 3. Cleanup (Delete Queue and Exchange)
	log.Println(" [Manager] Cleaning up restaurant...")

	_, err = ch.QueueDelete(
		sushi.QueueName,
		false, // ifUnused
		false, // ifEmpty
		false, // noWait
	)
	if err != nil {
		log.Printf("Failed to delete queue: %s", err)
	} else {
		log.Println(" [Manager] Deleted sushi plate queue.")
	}

	err = ch.ExchangeDelete(
		sushi.ExchangeName,
		false, // ifUnused
		false, // noWait
	)
	if err != nil {
		log.Printf("Failed to delete exchange: %s", err)
	} else {
		log.Println(" [Manager] Deleted sushi events exchange.")
	}

	log.Println(" [Manager] Restaurant closed.")
}
