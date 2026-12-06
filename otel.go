package porm

import (
	"context"
	"maps"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// withTrace adds the trace context of ctx (traceparent, and baggage if
// any) to an outbox message's headers, so the trace continues through the
// broker to the consumers. Without an active span it adds nothing.
func withTrace(ctx context.Context, headers map[string]string) map[string]string {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if len(carrier) == 0 {
		return headers
	}
	out := maps.Clone(headers)
	if out == nil {
		out = map[string]string{}
	}
	for k, v := range carrier {
		if _, set := out[k]; !set {
			out[k] = v
		}
	}
	return out
}

// traceContext returns ctx carrying the trace recorded in a message's
// headers, so the relay publishes it within the original request's trace.
func traceContext(ctx context.Context, headers map[string]string) context.Context {
	if len(headers) == 0 {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(headers))
}
