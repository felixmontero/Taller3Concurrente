package main

import (
	"fmt"
	"log"

	"taller_rabbit/internal/sushi"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	// 1. Connectar
	conn, ch := sushi.Connect()
	defer conn.Close()
	defer ch.Close()

	// 2. Publicar Event d'Expulsió
	fmt.Println("El manager tanca el restaurant!")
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
		log.Printf("Error al publicar event Expel: %s", err)
	}

	// 3. Neteja (Esborrar Cua i Exchange)
	fmt.Println("Netejant el restaurant...")

	_, err = ch.QueueDelete(
		sushi.QueueName,
		false, // si no s'usa (ifUnused)
		false, // si està buida (ifEmpty)
		false, // no esperar (noWait)
	)
	if err != nil {
		log.Printf("Error al esborrar la cua: %s", err)
	} else {
		fmt.Println("Cua de plats de sushi esborrada.")
	}

	err = ch.ExchangeDelete(
		sushi.ExchangeName,
		false, // si no s'usa (ifUnused)
		false, // no esperar (noWait)
	)
	if err != nil {
		log.Printf("Error al esborrar exchange: %s", err)
	} else {
		fmt.Println("Exchange d'events sushi esborrat.")
	}

	fmt.Println("Restaurant tancat. Bona nit!")
}
