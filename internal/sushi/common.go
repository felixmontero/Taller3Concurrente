package sushi

import (
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	QueueName         = "sushi_plate"
	ExchangeName      = "sushi_events"
	ExchangeType      = "fanout"
	EventCooking      = "Cooking"
	EventPlateReady   = "PlateReady"
	EventManagerExpel = "ManagerExpel"
)

var SushiTypes = []string{"Nigiri Salmó", "Sashimi Tonyina", "Maki Cranc"}

func FailOnError(err error, msg string) {
	if err != nil {
		log.Panicf("%s: %s", msg, err)
	}
}

// Helper to connect
func Connect() (*amqp.Connection, *amqp.Channel) {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	FailOnError(err, "Failed to connect to RabbitMQ")

	ch, err := conn.Channel()
	FailOnError(err, "Failed to open a channel")

	return conn, ch
}
