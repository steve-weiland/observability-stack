// Package amqpx is a thin wrapper around rabbitmq/amqp091-go for V1.
//
// DELIBERATE V1 OMISSION: this package contains NO traceparent inject or
// extract code. Publish writes only message_id + delivery_mode; Consume
// hands the body to a handler with a context.Background()-derived ctx.
// That's the bug behind §6 F1; V2's diff *adds* propagation here.
package amqpx

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Queue names — both queues durable, both consumers manual-ack (OBS-10/11/12).
const (
	QueueRawEvents      = "raw-events"
	QueueEnrichedEvents = "enriched-events"
)

// Connect opens an AMQP connection and a single channel.
// Caller is responsible for Close on both at shutdown (OBS-80).
func Connect(url string) (*amqp.Connection, *amqp.Channel, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, nil, fmt.Errorf("amqp dial: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("amqp channel: %w", err)
	}
	return conn, ch, nil
}

// DeclareTopology declares both V1 queues. Idempotent.
func DeclareTopology(ch *amqp.Channel) error {
	for _, q := range []string{QueueRawEvents, QueueEnrichedEvents} {
		if _, err := ch.QueueDeclare(q, true /* durable */, false, false, false, nil); err != nil {
			return fmt.Errorf("declare %s: %w", q, err)
		}
	}
	return nil
}

// Publish sends a JSON body to a queue with persistent delivery.
// V1: headers stay nil — no traceparent inject (the F1 bug, by design).
func Publish(ctx context.Context, ch *amqp.Channel, queue, messageID string, body []byte) error {
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return ch.PublishWithContext(pubCtx,
		"",    // default exchange
		queue, // routing key = queue name
		false, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    messageID,
			Timestamp:    time.Now().UTC(),
			Body:         body,
		},
	)
}

// Consume registers a consumer with manual ack and the given prefetch.
// The handler must Ack/Nack each delivery itself.
//
// V1: the ctx passed to handler is just `parent` — there's no context
// extraction from delivery.Headers. That's the F1 bug.
func Consume(
	parent context.Context,
	ch *amqp.Channel,
	queue string,
	prefetch int,
	consumerTag string,
	handler func(ctx context.Context, d amqp.Delivery),
) error {
	if err := ch.Qos(prefetch, 0, false); err != nil {
		return fmt.Errorf("qos: %w", err)
	}
	deliveries, err := ch.Consume(queue, consumerTag, false /* manual ack */, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume %s: %w", queue, err)
	}
	go func() {
		for d := range deliveries {
			// Goroutine-per-message bounded by prefetch (OBS-40/60).
			go handler(parent, d)
		}
	}()
	return nil
}
