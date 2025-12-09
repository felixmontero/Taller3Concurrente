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

// Genera números aleatoris que sumen exactament 10
func generarPeces() (int, int, int) {
	// Primer generem dos punts de tall aleatoris entre 1 i 9
	// per assegurar que cada tipus tingui almenys 1 peça
	punts := make([]int, 2)
	punts[0] = rand.Intn(8) + 1 // 1-8
	punts[1] = rand.Intn(8) + 1 // 1-8

	// Ordenar els punts
	if punts[0] > punts[1] {
		punts[0], punts[1] = punts[1], punts[0]
	}

	// Si són iguals, ajustar
	if punts[0] == punts[1] {
		if punts[1] < 8 {
			punts[1]++
		} else {
			punts[0]--
		}
	}

	numNiguiri := punts[0]
	numSashimi := punts[1] - punts[0]
	numMaki := 10 - punts[1]

	// Assegurar mínim 1 de cada
	if numNiguiri < 1 {
		numNiguiri = 1
	}
	if numSashimi < 1 {
		numSashimi = 1
	}
	if numMaki < 1 {
		numMaki = 1
	}

	return numNiguiri, numSashimi, numMaki
}

func main() {
	// 1. Connectar
	conn, ch := sushi.Connect()
	defer conn.Close()
	defer ch.Close()

	// 2. Configurar Infraestructura (Assegurar que Exchange i Cua existeixen)
	q_plate, err := sushi.SetupInfrastructure(ch)
	sushi.FailOnError(err, "Error al configurar infraestructura")

	// 3. Configurar Listener de Broadcast (per senyals del Manager i PlateEmpty)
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

	// Canal intern per senyalitzar que el plat està buit
	plateEmpty := make(chan bool, 1)

	// Goroutine per gestionar events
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
					log.Println("El manager ens ha expulsat! Tancant cuina...")
					cancel() // Aturar bucle principal
					return
				case sushi.EventPlateEmpty:
					// Els clients han buidat el plat, podem cuinar de nou
					select {
					case plateEmpty <- true:
					default:
						// Si el canal ja té un valor, no bloquejar
					}
				}
			}
		}
	}()

	fmt.Println("El cuiner de sushi ja és aquí")

	// Variable per controlar si és la primera vegada
	primerPlat := true

	// 4. Bucle Principal de Cuina
	for {
		select {
		case <-ctx.Done():
			return
		default:
			// Si no és el primer plat, esperar que el plat estigui buit
			if !primerPlat {
				fmt.Println("\nEsperant que els clients buidin el plat...")
				select {
				case <-ctx.Done():
					return
				case <-plateEmpty:
					fmt.Println("El plat s'ha buidat! Preparant més sushi...")
				}
			}
			primerPlat = false

			// Preparar un plat amb peces que SEMPRE sumen 10
			numNiguiri, numSashimi, numMaki := generarPeces()

			fmt.Printf("\nEl cuiner prepararà un plat amb:\n")
			fmt.Printf("  %d peces de niguiri de salmó\n", numNiguiri)
			fmt.Printf("  %d peces de sashimi de tonyina\n", numSashimi)
			fmt.Printf("  %d peces de maki de cranc\n", numMaki)
			fmt.Printf("  Total: %d peces\n", numNiguiri+numSashimi+numMaki)

			// Guardar les peces en un slice per publicar-les totes al final
			var peces []string

			// Preparar niguiri
			for i := 0; i < numNiguiri; i++ {
				select {
				case <-ctx.Done():
					return
				default:
					time.Sleep(time.Duration(rand.Intn(300)+100) * time.Millisecond)
					peces = append(peces, "niguiri de salmó")
					fmt.Printf("%s [x] Posa dins el plat niguiri de salmó\n", time.Now().Format("2006/01/02 15:04:05"))
				}
			}

			// Preparar sashimi
			for i := 0; i < numSashimi; i++ {
				select {
				case <-ctx.Done():
					return
				default:
					time.Sleep(time.Duration(rand.Intn(300)+100) * time.Millisecond)
					peces = append(peces, "sashimi de tonyina")
					fmt.Printf("%s [x] Posa dins el plat sashimi de tonyina\n", time.Now().Format("2006/01/02 15:04:05"))
				}
			}

			// Preparar maki
			for i := 0; i < numMaki; i++ {
				select {
				case <-ctx.Done():
					return
				default:
					time.Sleep(time.Duration(rand.Intn(300)+100) * time.Millisecond)
					peces = append(peces, "maki de cranc")
					fmt.Printf("%s [x] Posa dins el plat maki de cranc\n", time.Now().Format("2006/01/02 15:04:05"))
				}
			}

			// PRIMER: Publicar TOTES les peces a la cua (el plat està ple)
			for _, peca := range peces {
				err = ch.PublishWithContext(ctx,
					"",           // exchange (directe a la cua)
					q_plate.Name, // routing key
					false,        // mandatory
					false,        // immediate
					amqp.Publishing{
						ContentType: "text/plain",
						Body:        []byte(peca),
					})
				if err != nil {
					log.Printf("Error al publicar: %s", err)
				}
			}

			// DESPRÉS: Avisar als clients que el plat està ple (event PlateReady)
			err = ch.PublishWithContext(ctx,
				sushi.ExchangeName, // exchange (broadcast a tots els clients)
				"",                 // routing key
				false,              // mandatory
				false,              // immediate
				amqp.Publishing{
					ContentType: "text/plain",
					Body:        []byte(sushi.EventPlateReady),
				})
			if err != nil {
				log.Printf("Error al publicar PlateReady: %s", err)
			} else {
				fmt.Println("Podeu menjar!")
			}

			// NO FEM SLEEP FIX! Esperarem el senyal PlateEmpty al següent cicle
		}
	}
}
