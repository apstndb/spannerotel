package tracing

import (
	"context"
	"fmt"
	"io"

	texporter "github.com/GoogleCloudPlatform/opentelemetry-operations-go/exporter/trace"
	oteloc "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/bridge/opencensus"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Exporter selects where spans are exported.
type Exporter string

const (
	ExporterCloudTrace Exporter = "cloud-trace"
	ExporterStdout     Exporter = "stdout"
)

// Config configures a TracerProvider for Spanner client tracing.
type Config struct {
	Exporter Exporter
	// CloudTraceProject is required when Exporter is ExporterCloudTrace.
	CloudTraceProject string
	// StdoutWriter defaults to os.Stderr when Exporter is ExporterStdout.
	StdoutWriter io.Writer
	// PrettyStdout enables human-readable stdout output.
	PrettyStdout bool
}

// NewTracerProvider builds and registers a global TracerProvider.
// InstallOpenCensusBridge must be called when using cloud.google.com/go/spanner,
// which still emits OpenCensus spans.
func NewTracerProvider(cfg Config) (*sdktrace.TracerProvider, error) {
	exp, err := newExporter(cfg)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp))
	oteloc.SetTracerProvider(tp)
	return tp, nil
}

func newExporter(cfg Config) (sdktrace.SpanExporter, error) {
	switch cfg.Exporter {
	case ExporterStdout:
		opts := []stdouttrace.Option{stdouttrace.WithWriter(cfg.StdoutWriter)}
		if cfg.PrettyStdout {
			opts = append(opts, stdouttrace.WithPrettyPrint())
		}
		return stdouttrace.New(opts...)
	case ExporterCloudTrace:
		if cfg.CloudTraceProject == "" {
			return nil, fmt.Errorf("cloud trace project is required")
		}
		return texporter.New(texporter.WithProjectID(cfg.CloudTraceProject))
	default:
		return nil, fmt.Errorf("unknown trace exporter: %q", cfg.Exporter)
	}
}

// InstallOpenCensusBridge forwards OpenCensus spans from the Spanner client to OTel.
func InstallOpenCensusBridge() {
	opencensus.InstallTraceBridge()
}

// Shutdown flushes and stops the provider.
func Shutdown(ctx context.Context, tp *sdktrace.TracerProvider) error {
	if tp == nil {
		return nil
	}
	return tp.Shutdown(ctx)
}
