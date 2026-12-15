package slippy

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const tracingTestCorrelationID = "550e8400-e29b-41d4-a716-446655440000"

// recordedSpan keeps what the code under test put on a span.
type recordedSpan struct {
	noop.Span
	name   string
	kind   trace.SpanKind
	attrs  map[attribute.Key]string
	errors []error
}

func (s *recordedSpan) SetAttributes(kvs ...attribute.KeyValue) {
	for _, kv := range kvs {
		s.attrs[kv.Key] = kv.Value.String()
	}
}

func (s *recordedSpan) RecordError(err error, _ ...trace.EventOption) {
	s.errors = append(s.errors, err)
}

type recordingTracer struct {
	noop.Tracer
	provider *recordingTracerProvider
}

func (t recordingTracer) Start(
	ctx context.Context, name string, opts ...trace.SpanStartOption,
) (context.Context, trace.Span) {
	cfg := trace.NewSpanStartConfig(opts...)
	span := &recordedSpan{name: name, kind: cfg.SpanKind(), attrs: map[attribute.Key]string{}}
	span.SetAttributes(cfg.Attributes()...)
	t.provider.spans = append(t.provider.spans, span)
	return trace.ContextWithSpan(ctx, span), span
}

type recordingTracerProvider struct {
	noop.TracerProvider
	spans []*recordedSpan
}

func (p *recordingTracerProvider) Tracer(string, ...trace.TracerOption) trace.Tracer {
	return recordingTracer{provider: p}
}

// recordSpans installs a recording tracer provider for the duration of the test.
func recordSpans(t *testing.T) *recordingTracerProvider {
	t.Helper()
	provider := &recordingTracerProvider{}
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
	return provider
}

func TestStartSpans_RecordServiceNameAndKind(t *testing.T) {
	starters := map[string]func(context.Context, string, string, ...SpanOption) (context.Context, trace.Span){
		"StartSpan":            StartSpan,
		"StartOperationalSpan": StartOperationalSpan,
	}
	tests := []struct {
		name        string
		ctxService  string
		opts        []SpanOption
		wantService string
		wantKind    trace.SpanKind
	}{
		{name: "no service name and the default kind"},
		{name: "service name from the context", ctxService: "from-ctx", wantService: "from-ctx"},
		{
			name:        "the option wins over the context",
			ctxService:  "from-ctx",
			opts:        []SpanOption{WithServiceName("from-option")},
			wantService: "from-option",
		},
		{
			name:     "a non-default kind is passed on",
			opts:     []SpanOption{WithSpanKind(trace.SpanKindServer)},
			wantKind: trace.SpanKindServer,
		},
	}
	for starterName, start := range starters {
		for _, tt := range tests {
			t.Run(starterName+"/"+tt.name, func(t *testing.T) {
				provider := recordSpans(t)
				ctx := context.Background()
				if tt.ctxService != "" {
					ctx = ContextWithServiceName(ctx, tt.ctxService)
				}

				_, span := start(ctx, "op", tracingTestCorrelationID, tt.opts...)
				span.End()

				require.Len(t, provider.spans, 1)
				got := provider.spans[0]
				service, hasService := got.attrs["service.name"]
				assert.Equal(t, tt.wantService != "", hasService, "service.name is set only when one is known")
				assert.Equal(t, tt.wantService, service)
				assert.Equal(t, tt.wantKind, got.kind)
				assert.Equal(t, tracingTestCorrelationID, got.attrs["slippy.correlation_id"])
			})
		}
	}
}

func TestRecordJobExecutionSpan_NameAndError(t *testing.T) {
	tests := []struct {
		name         string
		component    string
		success      bool
		errorMessage string
		wantName     string
		wantErrors   int
	}{
		{name: "step only", success: true, wantName: "JobExecution:builds"},
		{name: "with component", component: "api", success: true, wantName: "JobExecution:builds:api"},
		{name: "failure without a message", wantName: "JobExecution:builds"},
		{name: "failure with a message", errorMessage: "exit 1", wantName: "JobExecution:builds", wantErrors: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provider := recordSpans(t)

			RecordJobExecutionSpan(context.Background(), tracingTestCorrelationID, "builds", tt.component,
				time.Now(), tt.success, tt.errorMessage)

			require.Len(t, provider.spans, 1)
			got := provider.spans[0]
			assert.Equal(t, tt.wantName, got.name)
			assert.Len(t, got.errors, tt.wantErrors)
			message, hasMessage := got.attrs["slippy.job.error_message"]
			assert.Equal(t, tt.errorMessage != "", hasMessage)
			assert.Equal(t, tt.errorMessage, message)
		})
	}
}

func TestDeserializeSpanContext(t *testing.T) {
	const (
		traceID = "0102030405060708090a0b0c0d0e0f10"
		spanID  = "1112131415161718"
	)
	tests := []struct {
		name        string
		serialized  *SerializedSpanContext
		wantValid   bool
		wantSampled bool
	}{
		{name: "nil"},
		{name: "no trace id", serialized: &SerializedSpanContext{SpanID: spanID}},
		{name: "no span id", serialized: &SerializedSpanContext{TraceID: traceID}},
		{name: "trace id is not hex", serialized: &SerializedSpanContext{TraceID: "zz", SpanID: spanID}},
		{name: "trace id has the wrong length", serialized: &SerializedSpanContext{TraceID: "0102", SpanID: spanID}},
		{name: "span id is not hex", serialized: &SerializedSpanContext{TraceID: traceID, SpanID: "zz"}},
		{name: "span id has the wrong length", serialized: &SerializedSpanContext{TraceID: traceID, SpanID: "1112"}},
		{
			name:        "no flags defaults to sampled",
			serialized:  &SerializedSpanContext{TraceID: traceID, SpanID: spanID},
			wantValid:   true,
			wantSampled: true,
		},
		{
			name:       "flags are honoured",
			serialized: &SerializedSpanContext{TraceID: traceID, SpanID: spanID, TraceFlags: "00"},
			wantValid:  true,
		},
		{
			name:        "flags of the wrong length keep the default",
			serialized:  &SerializedSpanContext{TraceID: traceID, SpanID: spanID, TraceFlags: "0000"},
			wantValid:   true,
			wantSampled: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := trace.SpanContextFromContext(DeserializeSpanContext(context.Background(), tt.serialized))

			require.Equal(t, tt.wantValid, got.IsValid())
			assert.Equal(t, tt.wantSampled, got.IsSampled())
			if tt.wantValid {
				assert.Equal(t, traceID, got.TraceID().String())
				assert.Equal(t, spanID, got.SpanID().String())
				assert.True(t, got.IsRemote())
			}
		})
	}
}
