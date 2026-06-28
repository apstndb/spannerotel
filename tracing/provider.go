package tracing

import (
	"context"
	"fmt"
	"io"
	"os"

	texporter "github.com/GoogleCloudPlatform/opentelemetry-operations-go/exporter/trace"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
)

// Exporter selects where spans are exported.
type Exporter string

const (
	ExporterCloudTrace Exporter = "cloud-trace"
	ExporterStdout     Exporter = "stdout"
	ExporterOTLP       Exporter = "otlp"
)

// Config configures a TracerProvider for Spanner client tracing.
type Config struct {
	Exporter Exporter
	// ServiceName is attached to exported spans. Defaults to "unknown_service".
	ServiceName string
	// CloudTraceProject is required when Exporter is ExporterCloudTrace.
	CloudTraceProject string
	// StdoutWriter defaults to os.Stderr when Exporter is ExporterStdout.
	StdoutWriter io.Writer
	// PrettyStdout enables human-readable stdout output.
	PrettyStdout bool
	// OTLPEndpoint is required when Exporter is ExporterOTLP (for example localhost:4317).
	OTLPEndpoint string
	// OTLPInsecure disables TLS for OTLP/gRPC (typical for local collectors).
	OTLPInsecure bool
}

// NewTracerProvider builds and registers a global TracerProvider.
func NewTracerProvider(cfg Config, opts ...sdktrace.TracerProviderOption) (*sdktrace.TracerProvider, error) {
	exp, err := newExporter(cfg)
	if err != nil {
		return nil, err
	}
	res, err := tracerResource(cfg.ServiceName)
	if err != nil {
		return nil, err
	}
	tpOpts := append([]sdktrace.TracerProviderOption{
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
	}, opts...)
	tp := sdktrace.NewTracerProvider(tpOpts...)
	otel.SetTracerProvider(tp)
	return tp, nil
}

func tracerResource(serviceName string) (*resource.Resource, error) {
	if serviceName == "" {
		serviceName = "unknown_service"
	}
	return resource.Merge(
		resource.Default(),
		resource.NewSchemaless(semconv.ServiceName(serviceName)),
	)
}

func newExporter(cfg Config) (sdktrace.SpanExporter, error) {
	switch cfg.Exporter {
	case ExporterStdout:
		w := cfg.StdoutWriter
		if w == nil {
			w = os.Stderr
		}
		opts := []stdouttrace.Option{stdouttrace.WithWriter(w)}
		if cfg.PrettyStdout {
			opts = append(opts, stdouttrace.WithPrettyPrint())
		}
		return stdouttrace.New(opts...)
	case ExporterCloudTrace:
		if cfg.CloudTraceProject == "" {
			return nil, fmt.Errorf("cloud trace project is required")
		}
		return texporter.New(texporter.WithProjectID(cfg.CloudTraceProject))
	case ExporterOTLP:
		if cfg.OTLPEndpoint == "" {
			return nil, fmt.Errorf("otlp endpoint is required")
		}
		opts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(cfg.OTLPEndpoint)}
		if cfg.OTLPInsecure {
			opts = append(opts, otlptracegrpc.WithInsecure())
		}
		return otlptracegrpc.New(context.Background(), opts...)
	default:
		return nil, fmt.Errorf("unknown trace exporter: %q", cfg.Exporter)
	}
}

// Shutdown flushes and stops the provider.
func Shutdown(ctx context.Context, tp *sdktrace.TracerProvider) error {
	if tp == nil {
		return nil
	}
	return tp.Shutdown(ctx)
}
