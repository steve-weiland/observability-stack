package amqpx

import (
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// The drain contract: after the deliveries channel closes (ch.Cancel),
// drain returns true only once every spawned handler has finished — the
// guarantee the old caller-owned WaitGroup pattern couldn't give (a
// handler's own wg.Add could race the caller's wg.Wait at counter 0).
func TestDrainWaitsForInFlightHandlers(t *testing.T) {
	deliveries := make(chan amqp.Delivery, 3)
	var finished atomic.Int32
	drain := dispatch(deliveries, func(amqp.Delivery) {
		time.Sleep(100 * time.Millisecond)
		finished.Add(1)
	})

	for range 3 {
		deliveries <- amqp.Delivery{}
	}
	close(deliveries)

	start := time.Now()
	if !drain(2 * time.Second) {
		t.Fatal("drain timed out; want completion")
	}
	if got := finished.Load(); got != 3 {
		t.Fatalf("drain returned with %d/3 handlers finished", got)
	}
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Fatalf("drain returned in %v — before the handlers could have finished", elapsed)
	}
}

func TestDrainTimesOutOnStuckHandler(t *testing.T) {
	deliveries := make(chan amqp.Delivery, 1)
	release := make(chan struct{})
	drain := dispatch(deliveries, func(amqp.Delivery) { <-release })

	deliveries <- amqp.Delivery{}
	close(deliveries)

	if drain(50 * time.Millisecond) {
		t.Fatal("drain reported completion while a handler was stuck")
	}
	close(release) // let the goroutine exit; no leak
}
