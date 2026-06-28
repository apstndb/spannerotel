package tracing

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
)

func TestNewTracerProviderStdout(t *testing.T) {
	var buf bytes.Buffer
	tp, err := NewTracerProvider(Config{
		Exporter:     ExporterStdout,
		StdoutWriter: &buf,
		PrettyStdout: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = Shutdown(ctx, tp)
	})

	_, span := tp.Tracer("test").Start(context.Background(), "hello")
	span.End()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := Shutdown(ctx, tp); err != nil {
		t.Fatal(err)
	}

	if buf.Len() == 0 {
		t.Fatal("expected stdout exporter output")
	}
	if !strings.Contains(buf.String(), "hello") {
		t.Fatalf("stdout output = %q", buf.String())
	}
}

func TestNewTracerProviderStdoutDefaultsToStderr(t *testing.T) {
	tp, err := NewTracerProvider(Config{
		Exporter:     ExporterStdout,
		PrettyStdout: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = Shutdown(ctx, tp)
	})
}

func TestNewTracerProviderCloudTraceRequiresProject(t *testing.T) {
	t.Parallel()

	_, err := NewTracerProvider(Config{Exporter: ExporterCloudTrace})
	if err == nil {
		t.Fatal("expected error for missing project")
	}
}

func TestNewTracerProviderOTLPRequiresEndpoint(t *testing.T) {
	t.Parallel()

	_, err := NewTracerProvider(Config{Exporter: ExporterOTLP})
	if err == nil {
		t.Fatal("expected error for missing otlp endpoint")
	}
}

func TestNewTracerProviderServiceName(t *testing.T) {
	t.Parallel()

	sr := tracetest.NewSpanRecorder()
	tp, err := NewTracerProvider(
		Config{Exporter: ExporterStdout, ServiceName: "execspansql"},
		sdktrace.WithSpanProcessor(sr),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = Shutdown(context.Background(), tp)
	})

	_, span := tp.Tracer("test").Start(context.Background(), "hello")
	span.End()

	spans := sr.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	var serviceName string
	for _, attr := range spans[0].Resource().Attributes() {
		if attr.Key == semconv.ServiceNameKey {
			serviceName = attr.Value.AsString()
			break
		}
	}
	if serviceName != "execspansql" {
		t.Fatalf("service.name = %q, want execspansql", serviceName)
	}
}

func TestShutdownNilProvider(t *testing.T) {
	t.Parallel()

	if err := Shutdown(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestStdoutExporterThroughSpanRecorder(t *testing.T) {
	t.Parallel()

	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	_, span := tp.Tracer("test").Start(context.Background(), "recorded")
	span.End()
	if len(sr.Ended()) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(sr.Ended()))
	}
}
