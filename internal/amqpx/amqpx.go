// Package amqpx is a thin wrapper around rabbitmq/amqp091-go.
//
// V2: Publish injects traceparent onto amqp.Publishing.Headers; Consume
// extracts it from delivery.Headers and uses the resulting context as the
// parent of the consumer span. F1 is closed — the three V1 fragmented
// trees fuse into one connected tree per request.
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
// V2: producer span + traceparent injected onto Headers (OBS-100).
func Publish(ctx context.Context, ch *amqp.Channel, queue, messageID string, body []byte) error {
	tracer := otel.Tracer("amqpx")
	ctx, span := tracer.Start(ctx, "amqp.publish "+queue,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.destination.name", queue),
			attribute.String("messaging.message.id", messageID),
			attribute.String("messaging.message.conversation_id", messageID),
			attribute.String("messaging.operation", "publish"),
		),
	)
	defer span.End()

	headers := amqp.Table{}
	otel.GetTextMapPropagator().Inject(ctx, AmqpHeaderCarrier(headers))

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
			Headers:      headers,
		},
	)
	if err != nil {
		span.RecordError(err)
	}
	return err
}

// Consume registers a consumer with manual ack and the given prefetch.
// V2: traceparent extracted from delivery.Headers; consumer span is a
// child of the producer's span across the wire (OBS-101).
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
	propagator := otel.GetTextMapPropagator()
	go func() {
		for d := range deliveries {
			// Goroutine-per-message bounded by prefetch (OBS-40/60).
			go func(d amqp.Delivery) {
				// V2: extract traceparent from headers (nil-safe — Extract
				// just returns the input ctx unchanged if Headers is nil).
				parentCtx := propagator.Extract(parent, AmqpHeaderCarrier(d.Headers))
				ctx, span := tracer.Start(parentCtx, "amqp.consume "+queue,
					trace.WithSpanKind(trace.SpanKindConsumer),
					trace.WithAttributes(
						attribute.String("messaging.system", "rabbitmq"),
						attribute.String("messaging.source.name", queue),
						attribute.String("messaging.message.id", d.MessageId),
						attribute.String("messaging.message.conversation_id", d.MessageId),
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
