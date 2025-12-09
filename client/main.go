package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"taller_rabbit/internal/sushi"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	// Hora d'entrada al restaurant (per calcular timeout de 2 minuts)
	horaEntrada := time.Now()

	// 1. Connectar
	conn, ch := sushi.Connect()
	defer conn.Close()
	defer ch.Close()

	// 2. Configurar QoS - prefetch=1 per assegurar distribució Round Robin
	// i que QueueInspect funcioni correctament
	err := ch.Qos(
		1,     // prefetch count - només 1 missatge a la vegada
		0,     // prefetch size
		false, // global
	)
	sushi.FailOnError(err, "Error al configurar QoS")

	// 3. Configurar Infraestructura (Assegurar que Exchange i Cua existeixen)
	q_plate, err := sushi.SetupInfrastructure(ch)
	sushi.FailOnError(err, "Error al configurar infraestructura")

	// 4. Configurar Listener de Broadcast (per senyals del Manager)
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

	// 5. Consumir Plats de Sushi - AMB MANUAL ACK
	msgs_sushi, err := ch.Consume(
		q_plate.Name, // cua
		"",           // consumer
		false,        // auto-ack = FALSE (manual acknowledgment)
		false,        // exclusive
		false,        // no-local
		false,        // no-wait
		nil,          // args
	)
	sushi.FailOnError(err, "Error al registrar consumidor de sushi")

	// Context per gestionar el tancament amb TIMEOUT de 2 minuts
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Control per evitar enviar múltiples PlateEmpty
	var plateEmptyMu sync.Mutex
	plateEmptySent := false

	// Goroutine per gestionar events del manager i PlateReady
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-msgs_events:
				if !ok {
					return
				}
				switch string(d.Body) {
				case sushi.EventManagerExpel:
					fmt.Println("El manager ens ha expulsat!")
					cancel()
					return
				case sushi.EventPlateReady:
					// El cuiner ha preparat un nou plat, resetejar flag
					plateEmptyMu.Lock()
					plateEmptySent = false
					plateEmptyMu.Unlock()
					fmt.Println("El cuiner ha omplert el plat!")
				}
			}
		}
	}()

	// Decidir quantes peces menjarà avui (entre 3 i 12 peces)
	pecesTotal := rand.Intn(10) + 3
	pecesActual := 0

	fmt.Println("Bon vespre vinc a sopar de sushi")
	fmt.Printf("Avui menjaré %d peces\n", pecesTotal)
	fmt.Println("Esperant sushi...")

	for {
		select {
		case <-ctx.Done():
			// Comprovar si és per timeout o per expulsió
			tempsTranscorregut := time.Since(horaEntrada)
			if tempsTranscorregut >= 2*time.Minute {
				fmt.Printf("Han passat 2 minuts! He de marxar. He menjat %d/%d peces.\n", pecesActual, pecesTotal)
			} else if pecesActual >= pecesTotal {
				fmt.Println("Ja estic ple. Bona nit!")
			} else {
				fmt.Printf("M'han expulsat! He menjat %d/%d peces.\n", pecesActual, pecesTotal)
			}
			return

		case d, ok := <-msgs_sushi:
			if !ok {
				fmt.Println("La cua s'ha tancat. Marxo.")
				return
			}

			if pecesActual >= pecesTotal {
				// Rebutjar el missatge per que un altre client el pugui agafar
				d.Nack(false, true)
				fmt.Println("Ja estic ple. Bona nit!")
				return
			}

			// Agafar una peça del plat
			pecesActual++
			tipusSushi := string(d.Body)

			fmt.Println("....")
			fmt.Printf("%s Ha agafat un %s (%d/%d)\n",
				time.Now().Format("2006/01/02 15:04:05"),
				tipusSushi,
				pecesActual,
				pecesTotal)

			// Confirmar que hem processat el missatge (ACK)
			d.Ack(false)

			// Simular temps menjant
			time.Sleep(time.Duration(rand.Intn(500)+300) * time.Millisecond)

			// Comprovar si ja hem menjat tot
			if pecesActual >= pecesTotal {
				fmt.Println("Ja estic ple. Bona nit!")
				checkAndNotifyPlateEmpty(ch, q_plate.Name, ctx, &plateEmptyMu, &plateEmptySent)
				return
			}

			// Després de menjar, comprovar si el plat està buit
			checkAndNotifyPlateEmpty(ch, q_plate.Name, ctx, &plateEmptyMu, &plateEmptySent)
		}
	}
}

// checkAndNotifyPlateEmpty comprova si la cua està buida i envia l'event PlateEmpty (només una vegada)
func checkAndNotifyPlateEmpty(ch *amqp.Channel, queueName string, ctx context.Context, mu *sync.Mutex, sent *bool) {
	mu.Lock()
	defer mu.Unlock()

	// Si ja hem enviat PlateEmpty, no tornar a enviar
	if *sent {
		return
	}

	// Utilitzar QueueInspect per obtenir el nombre de missatges a la cua
	q, err := ch.QueueInspect(queueName)
	if err != nil {
		return
	}

	// Si la cua està buida, enviar l'event PlateEmpty
	if q.Messages == 0 {
		fmt.Println("El plat s'ha buidat! Avisem al cuiner...")
		err = ch.PublishWithContext(ctx,
			sushi.ExchangeName,
			"",
			false,
			false,
			amqp.Publishing{
				ContentType: "text/plain",
				Body:        []byte(sushi.EventPlateEmpty),
			})
		if err != nil {
			log.Printf("Error al publicar PlateEmpty: %s", err)
		} else {
			*sent = true
		}
	}
}
