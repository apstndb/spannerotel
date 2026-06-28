package plantotrace

import (
	"context"
	"testing"

	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel"
)

func TestSpanCreatesPlanNodeChildren(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	stats := &sppb.ResultSetStats{
		QueryPlan: &sppb.QueryPlan{
			PlanNodes: []*sppb.PlanNode{
				{
					Index:       0,
					DisplayName: "Root",
					Kind:        sppb.PlanNode_RELATIONAL,
					ChildLinks: []*sppb.PlanNode_ChildLink{
						{ChildIndex: 1, Type: "Child"},
					},
				},
				{
					Index:       1,
					DisplayName: "Scan",
					Kind:        sppb.PlanNode_RELATIONAL,
				},
			},
		},
	}

	ctx, span := tp.Tracer("test").Start(context.Background(), "query")
	defer span.End()

	Span(ctx, stats)

	if len(sr.Ended()) < 2 {
		t.Fatalf("ended spans = %d, want at least 2 plan spans", len(sr.Ended()))
	}
}

func TestSpanNilPlan(t *testing.T) {
	t.Parallel()

	sr := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr)))
	Span(context.Background(), &sppb.ResultSetStats{})
	if len(sr.Ended()) != 0 {
		t.Fatalf("ended spans = %d, want 0", len(sr.Ended()))
	}
}
