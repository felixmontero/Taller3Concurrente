package main

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"taller_rabbit/internal/sushi"
)

func main() {
	// Hora d'entrada al restaurant (per calcular timeout de 2 minuts)
	horaEntrada := time.Now()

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

	// Context per gestionar el tancament amb TIMEOUT de 2 minuts
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Canal per senyalitzar quan el plat està llest
	plateReady := make(chan bool, 1)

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
					cancel() // Aturar bucle principal
					return
				case sushi.EventPlateReady:
					// Avisar que el plat està llest
					select {
					case plateReady <- true:
					default:
						// Si el canal ja té un valor, no bloquejar
					}
				}
			}
		}
	}()

	// Decidir quantes peces menjarà avui (entre 3 i 12 peces)
	pecesTotal := rand.Intn(10) + 3
	pecesActual := 0

	fmt.Println("Bon vespre vinc a sopar de sushi")
	fmt.Printf("Avui menjaré %d peces\n", pecesTotal)
	fmt.Println("Esperant que el cuiner ompli el plat...")

	// ESPERAR fins que el plat estigui ple (event PlateReady)
	potMenjar := false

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

		case <-plateReady:
			// El cuiner ha acabat d'omplir el plat, ara podem menjar!
			if !potMenjar {
				fmt.Println("El cuiner ha omplert el plat! Ara puc menjar!")
				potMenjar = true
			}

		case d, ok := <-msgs_sushi:
			if !ok {
				fmt.Println("La cua s'ha tancat. Marxo.")
				return
			}

			// Només menjar si el plat està llest
			if !potMenjar {
				fmt.Println("Esperant que el cuiner acabi d'omplir el plat...")
				// Tornar a posar el missatge? No podem amb RabbitMQ auto-ack
				// El disseny és que el cuiner publica les peces DESPRÉS de preparar-les totes
				// i ABANS d'enviar PlateReady. Però com que és async, pot arribar abans.
				// La solució és que el cuiner primer omple el plat i després avisa.
				continue
			}

			if pecesActual >= pecesTotal {
				fmt.Println("Ja estic ple. Bona nit!")
				return
			}

			// Agafar una peça del plat - el missatge conté el tipus de sushi
			pecesActual++
			tipusSushi := string(d.Body)

			fmt.Println("....")
			fmt.Printf("%s Ha agafat un %s (%d/%d)\n",
				time.Now().Format("2006/01/02 15:04:05"),
				tipusSushi,
				pecesActual,
				pecesTotal)

			// Simular temps menjant
			time.Sleep(time.Duration(rand.Intn(500)+300) * time.Millisecond)

			// Comprovar si ja hem menjat tot
			if pecesActual >= pecesTotal {
				fmt.Println("Ja estic ple. Bona nit!")
				return
			}

			// Si el plat s'ha buidat, esperar al següent plat
			// (potMenjar es quedarà true fins que acabem)
		}
	}
}
