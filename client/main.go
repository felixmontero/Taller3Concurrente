package main

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"taller_rabbit/internal/sushi"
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
	// Declarar una cua exclusiva temporal per aquest client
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

	// 4. Consumir Plats de Sushi
	msgs_sushi, err := ch.Consume(
		q_plate.Name, // cua
		"",           // consumer
		true,         // auto-ack
		false,        // exclusive
		false,        // no-local
		false,        // no-wait
		nil,          // args
	)
	sushi.FailOnError(err, "Error al registrar consumidor de sushi")

	// Context per gestionar el tancament
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Goroutine per gestionar events
	go func() {
		for d := range msgs_events {
			if string(d.Body) == sushi.EventManagerExpel {
				fmt.Println("El manager ens ha expulsat!")
				cancel() // Aturar bucle principal
				return
			}
		}
	}()

	// Decidir quantes peces menjarà avui
	pecesTotal := rand.Intn(10) + 3
	pecesActual := 0

	fmt.Println("Bon vespre vinc a sopar de sushi")
	fmt.Printf("Avui menjaré %d peces\n", pecesTotal)

	for {
		select {
		case <-ctx.Done():
			fmt.Println("Ja estic ple. Bona nit")
			return
		case d := <-msgs_sushi:
			if pecesActual >= pecesTotal {
				fmt.Println("Ja estic ple. Bona nit")
				return
			}

			// Agafar una peça del plat
			pecesActual++
			tipusSushi := sushi.SushiTypes[rand.Intn(len(sushi.SushiTypes))]

			fmt.Println("....")
			fmt.Printf("%s Ha agafat un %s (%d/%d)\n",
				time.Now().Format("2006/01/02 15:04:05"),
				tipusSushi,
				pecesActual,
				pecesTotal)

			// Mostrar quantes peces queden al plat (simulat)
			pecesPlat := rand.Intn(10)
			fmt.Printf("Al plat hi ha %d peces\n", pecesPlat)

			// Simular temps menjant
			time.Sleep(time.Duration(rand.Intn(500)+300) * time.Millisecond)

			// Ignorar el contingut real del missatge
			_ = d
		}
	}
}
