package interceptor

import (
	"context"
	"io"
	"strconv"
	"strings"

	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	plantotrace "github.com/apstndb/spannerotel/internal/plantotrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type interceptorOption struct {
	statsSpanDecorators  []StatsSpanDecorator
	headerSpanDecorators []HeaderSpanDecorator
}

type Option func(*interceptorOption)

// WithDefaultDecorators records elapsed time and GFE timing.
func WithDefaultDecorators() Option {
	return func(option *interceptorOption) {
		WithStatsSpanDecorators(elapsedTimeSpanDecorator)(option)
		WithHeaderSpanDecorators(gfeServerTimingSpanDecorator)(option)
	}
}

// WithQueryText records raw query text from Spanner query stats as a span attribute.
// SQL text can include sensitive literals, comments, and identifiers.
func WithQueryText() Option {
	return WithStatsSpanDecorators(queryTextSpanDecorator)
}

func WithStatsSpanDecorators(decorators ...StatsSpanDecorator) Option {
	return func(o *interceptorOption) {
		o.statsSpanDecorators = append(o.statsSpanDecorators, decorators...)
	}
}

func WithHeaderSpanDecorators(decorators ...HeaderSpanDecorator) Option {
	return func(o *interceptorOption) {
		o.headerSpanDecorators = append(o.headerSpanDecorators, decorators...)
	}
}

func StreamInterceptor(opts ...Option) grpc.StreamClientInterceptor {
	var o interceptorOption
	for _, option := range opts {
		option(&o)
	}
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, callOpts ...grpc.CallOption) (grpc.ClientStream, error) {
		stream, err := streamer(ctx, desc, cc, method, callOpts...)
		if err != nil {
			return nil, err
		}
		return &clientStream{
			ClientStream:         stream,
			statsSpanDecorators:  o.statsSpanDecorators,
			headerSpanDecorators: o.headerSpanDecorators,
		}, nil
	}
}

type clientStream struct {
	grpc.ClientStream
	statsSpanDecorators  []StatsSpanDecorator
	headerSpanDecorators []HeaderSpanDecorator
	headerProcessed      bool
}

func (s *clientStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err != nil && err != io.EOF {
		return err
	}

	ctx := s.ClientStream.Context()
	sp := trace.SpanFromContext(ctx)
	if err == nil {
		if stats := statsFromMessage(m); stats != nil {
			for _, dec := range s.statsSpanDecorators {
				dec(ctx, sp, stats)
			}
			plantotrace.Span(ctx, stats)
		}
	}

	if !s.headerProcessed {
		if md, hdrErr := s.ClientStream.Header(); hdrErr == nil {
			for _, dec := range s.headerSpanDecorators {
				dec(ctx, sp, md)
			}
			s.headerProcessed = true
		}
	}

	return err
}

func statsFromMessage(m any) *sppb.ResultSetStats {
	switch msg := m.(type) {
	case *sppb.PartialResultSet:
		return msg.GetStats()
	case *sppb.ResultSet:
		return msg.GetStats()
	default:
		return nil
	}
}

type StatsSpanDecorator func(ctx context.Context, span trace.Span, stats *sppb.ResultSetStats)
type HeaderSpanDecorator func(ctx context.Context, span trace.Span, header metadata.MD)

type serverTiming struct {
	Name       string
	DurationMs int
	Extra      map[string]string
}

func split2(s, sep string) (head, rest string) {
	ss := strings.SplitN(s, sep, 2)
	if len(ss) > 1 {
		return ss[0], ss[1]
	}
	return ss[0], ""
}

func parseServerTiming(raw string) serverTiming {
	var duration int
	name, rest := split2(raw, ";")
	name = strings.TrimSpace(name)
	extra := make(map[string]string)
	for _, v := range strings.Split(rest, ";") {
		key, value := split2(strings.TrimSpace(v), "=")
		if strings.EqualFold(key, "dur") {
			if d, err := strconv.Atoi(value); err == nil {
				duration = d
			}
			continue
		}
		if key != "" {
			extra[key] = value
		}
	}
	return serverTiming{
		Name:       name,
		DurationMs: duration,
		Extra:      extra,
	}
}

const gfeServerTimingName = "gfet4t7"

func gfeServerTimingSpanDecorator(ctx context.Context, span trace.Span, header metadata.MD) {
	if !span.IsRecording() {
		return
	}
	for _, rawServerTiming := range header.Get("server-timing") {
		for _, part := range strings.Split(rawServerTiming, ",") {
			if st := parseServerTiming(strings.TrimSpace(part)); st.Name == gfeServerTimingName {
				span.SetAttributes(attribute.Int("gfe-server-timing", st.DurationMs))
			}
		}
	}
}

func queryTextSpanDecorator(ctx context.Context, span trace.Span, stats *sppb.ResultSetStats) {
	if !span.IsRecording() {
		return
	}
	qs := stats.GetQueryStats()
	if qs == nil {
		return
	}
	if v := qs.GetFields()["query_text"]; v != nil {
		span.SetAttributes(attribute.String("query_text", v.GetStringValue()))
	}
}

func elapsedTimeSpanDecorator(ctx context.Context, span trace.Span, stats *sppb.ResultSetStats) {
	if !span.IsRecording() {
		return
	}
	qs := stats.GetQueryStats()
	if qs == nil {
		return
	}
	if v := qs.GetFields()["elapsed_time"]; v != nil {
		span.SetAttributes(attribute.String("elapsed_time", v.GetStringValue()))
	}
}
