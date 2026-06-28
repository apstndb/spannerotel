package interceptor

import (
	"context"
	"io"
	"testing"

	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
)

type fakeClientStream struct {
	ctx context.Context
	msg   any
	err   error
	md    metadata.MD
}

func (f *fakeClientStream) Header() (metadata.MD, error) { return f.md, nil }
func (f *fakeClientStream) Trailer() metadata.MD         { return nil }
func (f *fakeClientStream) CloseSend() error             { return nil }
func (f *fakeClientStream) Context() context.Context     { return f.ctx }
func (f *fakeClientStream) SendMsg(any) error            { return nil }
func (f *fakeClientStream) RecvMsg(m any) error {
	if f.err != nil {
		return f.err
	}
	if src, ok := f.msg.(*sppb.PartialResultSet); ok {
		if dst, ok := m.(*sppb.PartialResultSet); ok {
			*dst = *src
		}
	}
	return nil
}

func TestRecvMsgDecoratesStatsAndHeaders(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	ctx, span := tp.Tracer("test").Start(context.Background(), "query")
	defer span.End()

	stats := &sppb.ResultSetStats{
		QueryStats: &structpb.Struct{Fields: map[string]*structpb.Value{
			"query_text":   structpb.NewStringValue("SELECT 1"),
			"elapsed_time": structpb.NewStringValue("1 msec"),
		}},
	}
	stream := &clientStream{
		ClientStream: &fakeClientStream{
			ctx: ctx,
			msg: &sppb.PartialResultSet{Stats: stats},
			md:  metadata.Pairs("server-timing", `gfet4t7;dur=12`),
		},
		statsSpanDecorators:  []StatsSpanDecorator{queryTextSpanDecorator, elapsedTimeSpanDecorator},
		headerSpanDecorators: []HeaderSpanDecorator{gfeServerTimingSpanDecorator},
	}

	var msg sppb.PartialResultSet
	if err := stream.RecvMsg(&msg); err != nil {
		t.Fatal(err)
	}

	span.End()
	spans := sr.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	got := spans[0].Attributes()
	want := []attribute.KeyValue{
		attribute.String("query_text", "SELECT 1"),
		attribute.String("elapsed_time", "1 msec"),
		attribute.Int("gfe-server-timing", 12),
	}
	for _, attr := range want {
		if !containsAttr(got, attr) {
			t.Fatalf("missing attribute %v in %v", attr, got)
		}
	}
}

func containsAttr(attrs []attribute.KeyValue, want attribute.KeyValue) bool {
	for _, attr := range attrs {
		if attr.Key != want.Key {
			continue
		}
		switch want.Value.Type() {
		case attribute.INT64:
			if attr.Value.AsInt64() == want.Value.AsInt64() {
				return true
			}
		default:
			if attr.Value.AsString() == want.Value.AsString() {
				return true
			}
		}
	}
	return false
}

func TestRecvMsgEOF(t *testing.T) {
	t.Parallel()

	stream := &clientStream{
		ClientStream: &fakeClientStream{ctx: context.Background(), err: io.EOF},
	}
	var msg sppb.PartialResultSet
	if err := stream.RecvMsg(&msg); err != io.EOF {
		t.Fatalf("err = %v, want EOF", err)
	}
}

func TestStatsFromMessage(t *testing.T) {
	t.Parallel()

	prs := &sppb.PartialResultSet{Stats: &sppb.ResultSetStats{}}
	if got := statsFromMessage(prs); got != prs.Stats {
		t.Fatalf("PartialResultSet stats mismatch")
	}
	rs := &sppb.ResultSet{Stats: &sppb.ResultSetStats{}}
	if got := statsFromMessage(rs); got != rs.Stats {
		t.Fatalf("ResultSet stats mismatch")
	}
	if got := statsFromMessage(struct{}{}); got != nil {
		t.Fatalf("unexpected stats from unknown type")
	}
}
