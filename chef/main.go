package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"time"

	"taller_rabbit/internal/sushi"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	// 1. Connectar
	conn, ch := sushi.Connect()
	defer conn.Close()
	defer ch.Close()

	// 2. Configurar Infraestructura (Assegurar que Exchange i Cua existeixen)
	q_plate, err := sushi.SetupInfrastructure(ch)
	sushi.FailOnError(err, "Error al configurar infraestructura")

	// 3. Configurar Listener de Broadcast (per senyals del Manager)
	// Declarar una cua exclusiva temporal per aquesta instància de cuiner
	q_events, err := ch.QueueDeclare(
		"",    // nom aleatori
		false, // durable
		false, // esborrar quan no s'usi
		true,  // exclusiva
		false, // no-wait
		nil,   // arguments
	)
	sushi.FailOnError(err, "Error al declarar una cua transitòria")

	// Bind (unir) al exchange
	err = ch.QueueBind(
		q_events.Name,      // nom cua
		"",                 // routing key
		sushi.ExchangeName, // exchange
		false,
		nil,
	)
	sushi.FailOnError(err, "Error al fer bind de la cua")

	// Consumir events
	msgs_events, err := ch.Consume(
		q_events.Name, // cua
		"",            // consumer
		true,          // auto-ack
		false,         // exclusive
		false,         // no-local
		false,         // no-wait
		nil,           // args
	)
	sushi.FailOnError(err, "Error al registrar consumidor d'events")

	// Context per gestionar el tancament
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Goroutine per gestionar events
	go func() {
		for d := range msgs_events {
			if string(d.Body) == sushi.EventManagerExpel {
				log.Println("El manager ens ha expulsat! Tancant cuina...")
				cancel() // Aturar bucle principal
				return
			}
		}
	}()

	fmt.Println("El cuiner de sushi ja és aquí")

	// 4. Bucle Principal de Cuina
	for {
		select {
		case <-ctx.Done():
			return
		default:
			// Preparar un plat amb peces aleatòries
			numNiguiri := rand.Intn(6) + 1
			numSashimi := rand.Intn(6) + 1
			numMaki := rand.Intn(6) + 1

			fmt.Printf("El cuiner prepararà un plat amb:\n")
			fmt.Printf("%d peces de niguiri de salmó\n", numNiguiri)
			fmt.Printf("%d peces de sashimi de tonyina\n", numSashimi)
			fmt.Printf("%d peces de maki de cranc\n", numMaki)

			// Posar niguiri
			for i := 0; i < numNiguiri; i++ {
				time.Sleep(time.Duration(rand.Intn(500)+200) * time.Millisecond)
				fmt.Printf("%s [x] Posa dins el plat niguiri de salmó\n", time.Now().Format("2006/01/02 15:04:05"))
			}

			// Posar sashimi
			for i := 0; i < numSashimi; i++ {
				time.Sleep(time.Duration(rand.Intn(500)+200) * time.Millisecond)
				fmt.Printf("%s [x] Posa dins el plat sashimi de tonyina\n", time.Now().Format("2006/01/02 15:04:05"))
			}

			// Posar maki
			for i := 0; i < numMaki; i++ {
				time.Sleep(time.Duration(rand.Intn(500)+200) * time.Millisecond)
				fmt.Printf("%s [x] Posa dins el plat maki de cranc\n", time.Now().Format("2006/01/02 15:04:05"))
			}

			// Publicar plat a la cua
			totalPeces := numNiguiri + numSashimi + numMaki
			body := fmt.Sprintf("%d", totalPeces)

			err = ch.PublishWithContext(ctx,
				"",           // exchange (directe a la cua)
				q_plate.Name, // routing key
				false,        // mandatory
				false,        // immediate
				amqp.Publishing{
					ContentType: "text/plain",
					Body:        []byte(body),
				})

			if err != nil {
				fmt.Printf("Error al publicar missatge: %s\n", err)
			} else {
				fmt.Println("Podeu menjar!")
			}

			// Simular temps entre plats
			time.Sleep(time.Duration(rand.Intn(1000)+500) * time.Millisecond)
		}
	}
}
