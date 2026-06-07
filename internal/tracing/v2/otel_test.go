package tracing

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/warpstreamlabs/bento/public/service"
)

func newRecordingTracerProvider(t *testing.T) (trace.TracerProvider, *tracetest.InMemoryExporter) {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	return tp, exporter
}

func TestInitSpansFromParentTextMap(t *testing.T) {
	t.Run("it will update the context for each message in the batch", func(t *testing.T) {
		textMap := map[string]any{
			"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		}

		msgOne := service.NewMessage([]byte("hello"))
		msgTwo := service.NewMessage([]byte("world"))

		batch := service.MessageBatch{msgOne, msgTwo}

		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}))
		tp := noop.NewTracerProvider()

		err := InitSpansFromParentTextMap(tp, "test", "", textMap, batch)
		assert.NoError(t, err)

		spanOne := trace.SpanFromContext(batch[0].Context())
		assert.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", spanOne.SpanContext().TraceID().String())
		assert.Equal(t, "00f067aa0ba902b7", spanOne.SpanContext().SpanID().String())

		spanTwo := trace.SpanFromContext(batch[1].Context())
		assert.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", spanTwo.SpanContext().TraceID().String())
		assert.Equal(t, "00f067aa0ba902b7", spanTwo.SpanContext().SpanID().String())
	})
}

func TestWithChildSpanLabel(t *testing.T) {
	t.Run("uses label as span name when label is provided", func(t *testing.T) {
		tp, exporter := newRecordingTracerProvider(t)
		part := service.NewMessage([]byte("hello"))

		_, span := WithChildSpan(tp, "processor", "my_processor", part)
		require.NotNil(t, span)
		span.Finish()

		spans := exporter.GetSpans()
		require.Len(t, spans, 1)
		assert.Equal(t, "my_processor", spans[0].Name)
		assert.Contains(t, spans[0].Attributes, attribute.String(componentTypeAttribute, "processor"))
	})

	t.Run("uses component type as span name when label is empty", func(t *testing.T) {
		tp, exporter := newRecordingTracerProvider(t)
		part := service.NewMessage([]byte("hello"))

		_, span := WithChildSpan(tp, "processor", "", part)
		require.NotNil(t, span)
		span.Finish()

		spans := exporter.GetSpans()
		require.Len(t, spans, 1)
		assert.Equal(t, "processor", spans[0].Name)
		assert.Contains(t, spans[0].Attributes, attribute.String(componentTypeAttribute, "processor"))
	})
}

func TestWithChildSpansLabel(t *testing.T) {
	t.Run("uses label as span name for each part when label is provided", func(t *testing.T) {
		tp, exporter := newRecordingTracerProvider(t)
		batch := service.MessageBatch{
			service.NewMessage([]byte("hello")),
			service.NewMessage([]byte("world")),
		}

		_, spans := WithChildSpans(tp, "input", "my_input", batch)
		for _, s := range spans {
			s.Finish()
		}

		recorded := exporter.GetSpans()
		require.Len(t, recorded, 2)
		for _, s := range recorded {
			assert.Equal(t, "my_input", s.Name)
			assert.Contains(t, s.Attributes, attribute.String(componentTypeAttribute, "input"))
		}
	})
}

func TestWithSiblingSpansLabel(t *testing.T) {
	t.Run("uses label as span name for each part when label is provided", func(t *testing.T) {
		tp, exporter := newRecordingTracerProvider(t)
		batch := service.MessageBatch{
			service.NewMessage([]byte("hello")),
			service.NewMessage([]byte("world")),
		}

		_, spans := WithSiblingSpans(tp, "output", "my_output", batch)
		for _, s := range spans {
			s.Finish()
		}

		recorded := exporter.GetSpans()
		require.Len(t, recorded, 2)
		for _, s := range recorded {
			assert.Equal(t, "my_output", s.Name)
			assert.Contains(t, s.Attributes, attribute.String(componentTypeAttribute, "output"))
		}
	})
}

func TestInitSpanLabel(t *testing.T) {
	t.Run("uses label as span name when label is provided", func(t *testing.T) {
		tp, exporter := newRecordingTracerProvider(t)
		part := service.NewMessage([]byte("hello"))

		part = InitSpan(tp, "processor", "my_processor", part)

		// End the span so it is flushed to the exporter.
		trace.SpanFromContext(part.Context()).End()

		spans := exporter.GetSpans()
		require.Len(t, spans, 1)
		assert.Equal(t, "my_processor", spans[0].Name)
		assert.Contains(t, spans[0].Attributes, attribute.String(componentTypeAttribute, "processor"))
	})
}

func TestInitSpansFromParentTextMapLabel(t *testing.T) {
	t.Run("uses label as span name when label is provided", func(t *testing.T) {
		textMap := map[string]any{
			"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		}

		batch := service.MessageBatch{
			service.NewMessage([]byte("hello")),
			service.NewMessage([]byte("world")),
		}

		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}))
		tp, exporter := newRecordingTracerProvider(t)

		err := InitSpansFromParentTextMap(tp, "input", "my_input", textMap, batch)
		require.NoError(t, err)

		for _, p := range batch {
			trace.SpanFromContext(p.Context()).End()
		}

		recorded := exporter.GetSpans()
		require.Len(t, recorded, 2)
		for _, s := range recorded {
			assert.Equal(t, "my_input", s.Name)
			assert.Contains(t, s.Attributes, attribute.String(componentTypeAttribute, "input"))
		}
	})
}
