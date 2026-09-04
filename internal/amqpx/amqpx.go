// Package amqpx is a thin wrapper around rabbitmq/amqp091-go.
//
// V2 (PR 1): Publish injects traceparent; Consume extracts it.
// V2 (PR 3): Consume records duration + dropped metrics; handlers return
//
//	Outcome and amqpx Ack/Nacks itself.
//
// V2 (PR 4): DeclareTopology declares per-source DLQs and configures the
//
//	source queues with x-dead-letter-* args, so a NackDrop is
//	routed to <queue>.dlq instead of vanishing.
package amqpx

import (
	"context"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Queue names — both source queues durable, both consumers manual-ack
// (OBS-10/11/12). V2 / PR 4 adds per-source DLQs (OBS-130/131).
const (
	QueueRawEvents         = "raw-events"
	QueueEnrichedEvents    = "enriched-events"
	QueueRawEventsDLQ      = "raw-events.dlq"
	QueueEnrichedEventsDLQ = "enriched-events.dlq"
)

// Outcome reports what the handler decided about a delivery; amqpx
// translates it into Ack/Nack and records the metric tag.
type Outcome int

const (
	OutcomeAck         Outcome = iota // success — ch.Ack
	OutcomeNackRequeue                // transient — ch.Nack(requeue=true)
	OutcomeNackDrop                   // terminal — ch.Nack(requeue=false); routed to DLQ once §3.13 lands
)

func (o Outcome) String() string {
	switch o {
	case OutcomeAck:
		return "ack"
	case OutcomeNackRequeue:
		return "nack_requeue"
	case OutcomeNackDrop:
		return "nack_drop"
	}
	return "unknown"
}

// Handler is the v2 consumer signature. The handler MUST return an
// Outcome; amqpx will Ack/Nack the delivery itself.
type Handler func(ctx context.Context, d amqp.Delivery) Outcome

var (
	metricsOnce      sync.Once
	consumeDuration  metric.Float64Histogram
	consumeDroppedCt metric.Int64Counter
)

func initMetrics() {
	metricsOnce.Do(func() {
		m := otel.Meter("amqpx")
		var err error
		consumeDuration, err = m.Float64Histogram(
			"messaging.consume.duration",
			metric.WithDescription("Time spent processing one AMQP delivery, by outcome."),
			metric.WithUnit("s"),
		)
		if err != nil {
			panic(fmt.Errorf("amqpx histogram: %w", err))
		}
		consumeDroppedCt, err = m.Int64Counter(
			"messaging.consume.dropped",
			metric.WithDescription("Deliveries terminally rejected (nack with requeue=false)."),
		)
		if err != nil {
			panic(fmt.Errorf("amqpx counter: %w", err))
		}
	})
}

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

// DeclareTopology declares the V2 topology — two source queues + two
// DLQs. Each source queue is configured with `x-dead-letter-exchange=""`
// (default exchange) and `x-dead-letter-routing-key=<queue>.dlq` so that
// any RabbitMQ-level message rejection (Nack with requeue=false, TTL
// expiry, queue length limit) is routed to its DLQ rather than dropped
// (OBS-131).
//
// Note: declaring an existing queue with mismatched args raises a
// RabbitMQ PRECONDITION_FAILED (channel error). When upgrading a
// V1-era broker to this V2 topology, wipe the broker's data dir
// (`docker compose down rabbitmq -v`) before bringing the stack up.
func DeclareTopology(ch *amqp.Channel) error {
	// DLQs first — plain durable queues, no consumers.
	for _, q := range []string{QueueRawEventsDLQ, QueueEnrichedEventsDLQ} {
		if _, err := ch.QueueDeclare(q, true /* durable */, false, false, false, nil); err != nil {
			return fmt.Errorf("declare %s: %w", q, err)
		}
	}
	// Source queues with DLX args pointing at their respective DLQs.
	sources := map[string]string{
		QueueRawEvents:      QueueRawEventsDLQ,
		QueueEnrichedEvents: QueueEnrichedEventsDLQ,
	}
	for src, dlq := range sources {
		args := amqp.Table{
			"x-dead-letter-exchange":    "", // default exchange
			"x-dead-letter-routing-key": dlq,
		}
		if _, err := ch.QueueDeclare(src, true /* durable */, false, false, false, args); err != nil {
			return fmt.Errorf("declare %s: %w", src, err)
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
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

// Consume registers a consumer with manual ack and the given prefetch.
// V2 / PR 1: traceparent extracted from delivery.Headers; consumer span is a
// child of the producer's span across the wire (OBS-101).
// V2 / PR 3: handler returns an Outcome; amqpx Ack/Nacks accordingly and
// records duration + dropped metrics.
//
// The returned drain supports graceful shutdown (OBS-80): after the caller
// cancels the consumer (ch.Cancel), drain blocks until every in-flight
// handler finishes, or the timeout passes (returns false). Consume owns the
// in-flight WaitGroup because it spawns the goroutines — a handler doing its
// own wg.Add races the caller's wg.Wait (Add at counter 0 concurrent with
// Wait is documented misuse).
func Consume(
	parent context.Context,
	ch *amqp.Channel,
	queue string,
	prefetch int,
	consumerTag string,
	handler Handler,
) (drain func(timeout time.Duration) bool, err error) {
	initMetrics()
	if err := ch.Qos(prefetch, 0, false); err != nil {
		return nil, fmt.Errorf("qos: %w", err)
	}
	deliveries, err := ch.Consume(queue, consumerTag, false /* manual ack */, false, false, false, nil)
	if err != nil {
		return nil, fmt.Errorf("consume %s: %w", queue, err)
	}
	tracer := otel.Tracer("amqpx")
	propagator := otel.GetTextMapPropagator()
	queueAttr := attribute.String("messaging.destination.name", queue)
	return dispatch(deliveries, func(d amqp.Delivery) {
		start := time.Now()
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

		outcome := handler(ctx, d)
		switch outcome {
		case OutcomeAck:
			_ = d.Ack(false)
		case OutcomeNackRequeue:
			_ = d.Nack(false, true)
			// Mark the span as error so tail-sampling keep-errors
			// holds onto the trace (even transient failures should
			// be available for post-mortem).
			span.SetStatus(codes.Error, "consumer returned nack_requeue")
		case OutcomeNackDrop:
			_ = d.Nack(false, false)
			span.SetStatus(codes.Error, "consumer returned nack_drop")
		}

		dur := time.Since(start).Seconds()
		attrs := metric.WithAttributes(queueAttr,
			attribute.String("outcome", outcome.String()),
		)
		consumeDuration.Record(ctx, dur, attrs)
		if outcome == OutcomeNackDrop {
			consumeDroppedCt.Add(ctx, 1, metric.WithAttributes(queueAttr))
		}
		span.End()
	}), nil
}

// dispatch runs one goroutine per delivery (bounded by the channel QoS
// prefetch — OBS-40/60) and returns a drain that waits for completion.
// Ordering that makes the drain race-free: every wg.Add happens on the
// dispatch loop before the goroutine spawns, and drain waits for the loop
// itself to end (deliveries channel closed by ch.Cancel) before wg.Wait —
// so no Add can start once Wait is running.
func dispatch(deliveries <-chan amqp.Delivery, run func(amqp.Delivery)) func(timeout time.Duration) bool {
	var wg sync.WaitGroup
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		for d := range deliveries {
			wg.Add(1)
			go func(d amqp.Delivery) {
				defer wg.Done()
				run(d)
			}(d)
		}
	}()
	return func(timeout time.Duration) bool {
		deadline := time.NewTimer(timeout)
		defer deadline.Stop()
		select {
		case <-loopDone:
		case <-deadline.C:
			return false
		}
		handlersDone := make(chan struct{})
		go func() { wg.Wait(); close(handlersDone) }()
		select {
		case <-handlersDone:
			return true
		case <-deadline.C:
			return false
		}
	}
}
