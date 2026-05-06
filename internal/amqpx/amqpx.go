// Package amqpx is a thin wrapper around rabbitmq/amqp091-go for V1.
//
// V1 instrumentation:
//   - Publish creates a producer span (kind=producer) but does NOT inject
//     traceparent onto the AMQP headers. The span exists locally; the
//     context never leaves this process.
//   - Consume creates a consumer span (kind=consumer) but does NOT extract
//     traceparent from the AMQP headers. The span is therefore a root
//     span on every delivery — disconnected from the publisher.
//
// That asymmetry — spans on both sides of the wire, but no propagation —
// is the load-bearing F1 bug. V2's diff adds two lines (one Inject in
// Publish, one Extract in Consume) and the trees fuse.
package amqpx

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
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
// Creates a producer span around the publish call.
//
// V1: amqp.Publishing.Headers stays nil — no traceparent inject. The
// producer span exists locally but isn't carried to the consumer. F1.
func Publish(ctx context.Context, ch *amqp.Channel, queue, messageID string, body []byte) error {
	tracer := otel.Tracer("amqpx")
	ctx, span := tracer.Start(ctx, "amqp.publish "+queue,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.destination.name", queue),
			attribute.String("messaging.message.id", messageID),
			attribute.String("messaging.operation", "publish"),
		),
	)
	defer span.End()

	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := ch.PublishWithContext(pubCtx,
		"",    // default exchange
		queue, // routing key = queue name
		false, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    messageID,
			Timestamp:    time.Now().UTC(),
			Body:         body,
			// V1: Headers intentionally nil — V2 will Inject traceparent here.
		},
	)
	if err != nil {
		span.RecordError(err)
	}
	return err
}

// Consume registers a consumer with manual ack and the given prefetch.
// Wraps each delivery in a consumer span so the work is visible in Tempo.
// The handler must Ack/Nack each delivery itself.
//
// V1: the span starts from `parent` — there's no extraction from
// d.Headers — so it's a fresh root on every delivery. F1.
// V2's diff: extract a context from d.Headers and use that as the
// span parent instead of `parent`.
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
	tracer := otel.Tracer("amqpx")
	go func() {
		for d := range deliveries {
			// Goroutine-per-message bounded by prefetch (OBS-40/60).
			go func(d amqp.Delivery) {
				// V1: no Extract from d.Headers — the span is rooted.
				ctx, span := tracer.Start(parent, "amqp.consume "+queue,
					trace.WithSpanKind(trace.SpanKindConsumer),
					trace.WithAttributes(
						attribute.String("messaging.system", "rabbitmq"),
						attribute.String("messaging.source.name", queue),
						attribute.String("messaging.message.id", d.MessageId),
						attribute.String("messaging.operation", "process"),
					),
				)
				defer span.End()
				handler(ctx, d)
			}(d)
		}
	}()
	return nil
}
