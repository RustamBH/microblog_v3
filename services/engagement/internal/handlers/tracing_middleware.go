package handlers

// internal/handlers/tracing_middleware.go
import (
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func (m *Middleware) TracingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		// Извлечение пропагатора (например, W3C Trace Context)
		ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.HeaderCarrier(r.Header))
		tracer := otel.Tracer("http-server")
		ctx, span := tracer.Start(ctx, r.Method+" "+r.URL.Path)
		defer span.End()

		// Добавляем атрибуты
		span.SetAttributes(
			semconv.HTTPMethodKey.String(r.Method),
			semconv.HTTPTargetKey.String(r.URL.Path),
		)

		r = r.WithContext(ctx)
		next.ServeHTTP(w, r)

		// после ответа можно добавить статус
		span.SetAttributes(semconv.HTTPStatusCodeKey.Int(rw.statusCode))
	})
}
