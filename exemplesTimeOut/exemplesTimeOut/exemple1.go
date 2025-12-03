package main

import (
	"fmt"
	"time"
)

func main() {
	done := make(chan struct{})

	// Simulem una tasca que tarda 3s
	go func() {
		time.Sleep(3 * time.Second)
		close(done)
	}()

	select {
	case <-done:
		fmt.Println("Tasca completada abans del timeout")
	case <-time.After(2 * time.Second): // timeout de 2 segons
		fmt.Println("Timeout: la tasca ha tardat massa")
	}
}
