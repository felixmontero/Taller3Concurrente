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
	EventPlateEmpty   = "PlateEmpty"
	EventManagerExpel = "ManagerExpel"
)

// Tipus de sushi
var SushiTypes = []string{"niguiri de salmó", "sashimi de tonyina", "maki de cranc"}

func FailOnError(err error, msg string) {
	if err != nil {
		log.Panicf("%s: %s", msg, err)
	}
}

// Helper per connectar
func Connect() (*amqp.Connection, *amqp.Channel) {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	FailOnError(err, "Error al connectar amb RabbitMQ")

	ch, err := conn.Channel()
	FailOnError(err, "Error al obrir un canal")

	return conn, ch
}

// Helper per configurar exchange i cua
func SetupInfrastructure(ch *amqp.Channel) (amqp.Queue, error) {
	// 1. Declarar Exchange (Fanout per events broadcast com "ManagerExpel")
	err := ch.ExchangeDeclare(
		ExchangeName, // nom
		ExchangeType, // tipus
		true,         // durable
		false,        // auto-deleted
		false,        // internal
		false,        // no-wait
		nil,          // arguments
	)
	FailOnError(err, "Error al declarar un exchange")

	// 2. Declarar Cua per Plats de Sushi (Patró Work Queue)
	q, err := ch.QueueDeclare(
		QueueName, // nom
		false,     // durable
		false,     // esborrar quan no s'usi
		false,     // exclusiva
		false,     // no-wait
		nil,       // arguments
	)
	FailOnError(err, "Error al declarar una cua")

	return q, nil
}
