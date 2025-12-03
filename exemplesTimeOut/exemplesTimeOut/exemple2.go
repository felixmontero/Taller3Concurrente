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

	// Timer reutilitzable: llegim de timeout.C quan expira
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()

	select {
	case <-done:
		fmt.Println("Tasca completada abans del timeout")
	case <-timer.C:
		fmt.Println("Timeout: la tasca ha tardat massa (via timer.C)")
	}
}
