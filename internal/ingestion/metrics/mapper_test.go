package metrics

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/optikklabs/ingest/internal/ingestion/metrics/schema"
	"github.com/optikklabs/ingest/internal/ingestion/metricseries"
	seriesschema "github.com/optikklabs/ingest/internal/ingestion/metricseries/schema"

	metricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricsdatapb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

func TestMapRequest_Validation(t *testing.T) {
	cases := []struct {
		name    string
		metric  *metricsdatapb.Metric
		wantErr string
	}{
		{
			name: "negative exp histogram buckets rejected",
			metric: &metricsdatapb.Metric{
				Name: "signed.latency",
				Data: &metricsdatapb.Metric_ExponentialHistogram{ExponentialHistogram: &metricsdatapb.ExponentialHistogram{
					AggregationTemporality: metricsdatapb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
					DataPoints:             []*metricsdatapb.ExponentialHistogramDataPoint{{TimeUnixNano: 1000, Negative: &metricsdatapb.ExponentialHistogramDataPoint_Buckets{BucketCounts: []uint64{1}}}},
				}},
			},
			wantErr: "negative exponential histogram",
		},
		{
			name: "missing gauge value rejected",
			metric: &metricsdatapb.Metric{
				Name: "empty.gauge",
				Data: &metricsdatapb.Metric_Gauge{Gauge: &metricsdatapb.Gauge{DataPoints: []*metricsdatapb.NumberDataPoint{{TimeUnixNano: 1000}}}},
			},
			wantErr: "missing a value",
		},
		{
			name: "aws.region preserved in both tables",
			metric: &metricsdatapb.Metric{
				Name: "cpu.test",
				Data: &metricsdatapb.Metric_Gauge{Gauge: &metricsdatapb.Gauge{DataPoints: []*metricsdatapb.NumberDataPoint{{TimeUnixNano: 1000, Value: &metricsdatapb.NumberDataPoint_AsDouble{AsDouble: 0.5}}}}},
			},
		},
	}
	res := &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{Key: "aws.region", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "us-east-1"}}}}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows, series, _, err := mapRequest(1, &metricspb.ExportMetricsServiceRequest{
				ResourceMetrics: []*metricsdatapb.ResourceMetrics{{Resource: res, ScopeMetrics: []*metricsdatapb.ScopeMetrics{{Metrics: []*metricsdatapb.Metric{tc.metric}}}}},
			})
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || rows[0].CloudRegion != "us-east-1" || series[0].ResourceAttributes["aws.region"] != "us-east-1" {
				t.Fatalf("err=%v row.CloudRegion=%q series.aws.region=%q", err, rows[0].CloudRegion, series[0].ResourceAttributes["aws.region"])
			}
		})
	}
}

func TestHistogramPresence(t *testing.T) {
	m := &metricsdatapb.Metric{Name: "duration"}
	row, _, err := expHistogramRow(rowHeader{}, m, "Delta", &metricsdatapb.ExponentialHistogramDataPoint{Count: 7, ZeroCount: 7})
	if err != nil || !math.IsNaN(row.HistSum) || !slices.Equal(row.HistBuckets, []float64{0}) || !slices.Equal(row.HistCounts, []uint64{7, 0}) {
		t.Fatal(row, err)
	}
	missing, _ := histogramRow(rowHeader{}, m, "Delta", &metricsdatapb.HistogramDataPoint{})
	zero, _ := histogramRow(rowHeader{}, m, "Delta", &metricsdatapb.HistogramDataPoint{Sum: new(float64)})
	if !math.IsNaN(missing.HistSum) || zero.HistSum != 0 {
		t.Fatal("missing and measured zero must differ")
	}
}

type recordingPublisher[T any] struct {
	count int
	err   error
}

func (p *recordingPublisher[T]) Publish(_ context.Context, rows []T) error {
	p.count += len(rows)
	return p.err
}

func TestRetryAfterMetadataFailure(t *testing.T) {
	data := new(recordingPublisher[*schema.Row])
	meta := &recordingPublisher[*seriesschema.SeriesRow]{err: errors.New("publish failed")}
	handler := NewHandler(data, meta, metricseries.NewDedup(10, time.Hour), nil)
	rows := []*schema.Row{{}}
	tags := []*seriesschema.SeriesRow{{Fingerprint: 1, MetricType: "Gauge"}, {Fingerprint: 1, MetricType: "Sum"}, {Fingerprint: 1, MetricType: "Sum", Unit: "ms"}}
	if handler.publishPair(t.Context(), rows, tags) == nil || data.count != 0 {
		t.Fatal("samples published before metadata")
	}
	meta.err = nil
	if err := handler.publishPair(t.Context(), rows, tags); err != nil || data.count != 1 || meta.count != 6 {
		t.Fatal(err, data.count, meta.count)
	}
}

func TestInvalidMetricTimestampsRejectBatch(t *testing.T) {
	for _, ns := range []uint64{0, 1 << 63} {
		for _, metric := range []*metricsdatapb.Metric{
			{Data: &metricsdatapb.Metric_Gauge{Gauge: &metricsdatapb.Gauge{DataPoints: []*metricsdatapb.NumberDataPoint{{TimeUnixNano: 1, Value: &metricsdatapb.NumberDataPoint_AsInt{AsInt: 1}}, {TimeUnixNano: ns}}}}},
			{Data: &metricsdatapb.Metric_Sum{Sum: &metricsdatapb.Sum{DataPoints: []*metricsdatapb.NumberDataPoint{{TimeUnixNano: 1, Value: &metricsdatapb.NumberDataPoint_AsInt{AsInt: 1}}, {TimeUnixNano: ns}}}}},
			{Data: &metricsdatapb.Metric_Summary{Summary: &metricsdatapb.Summary{DataPoints: []*metricsdatapb.SummaryDataPoint{{TimeUnixNano: 1}, {TimeUnixNano: ns}}}}},
			{Data: &metricsdatapb.Metric_Histogram{Histogram: &metricsdatapb.Histogram{DataPoints: []*metricsdatapb.HistogramDataPoint{{TimeUnixNano: 1}, {TimeUnixNano: ns}}}}},
			{Data: &metricsdatapb.Metric_ExponentialHistogram{ExponentialHistogram: &metricsdatapb.ExponentialHistogram{DataPoints: []*metricsdatapb.ExponentialHistogramDataPoint{{TimeUnixNano: 1}, {TimeUnixNano: ns}}}}},
		} {
			rows, series, usage, err := mapRequest(1, &metricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricsdatapb.ResourceMetrics{{ScopeMetrics: []*metricsdatapb.ScopeMetrics{{Metrics: []*metricsdatapb.Metric{metric}}}}}})
			if err == nil || !strings.Contains(err.Error(), "timestamp") || rows != nil || series != nil || usage != nil {
				t.Fatalf("%T: %v", metric.Data, err)
			}
		}
	}
}

func TestScopedSeriesAndMissingPoints(t *testing.T) {
	day := uint64(24 * time.Hour)
	scope := func(name string) *commonpb.InstrumentationScope { return &commonpb.InstrumentationScope{Name: name} }
	point := func(ts uint64) *metricsdatapb.NumberDataPoint {
		return &metricsdatapb.NumberDataPoint{TimeUnixNano: ts, Value: &metricsdatapb.NumberDataPoint_AsInt{AsInt: 2}}
	}
	metric := &metricsdatapb.Metric{Name: "x", Data: &metricsdatapb.Metric_Gauge{Gauge: &metricsdatapb.Gauge{DataPoints: []*metricsdatapb.NumberDataPoint{point(2 * day), point(day), {Flags: 1, TimeUnixNano: day}}}}}
	scopes := []*metricsdatapb.ScopeMetrics{{Scope: scope("a"), Metrics: []*metricsdatapb.Metric{metric}}, {Scope: scope("b"), Metrics: []*metricsdatapb.Metric{metric}}}
	rows, series, _, err := mapRequest(1, &metricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricsdatapb.ResourceMetrics{{ScopeMetrics: scopes}}})
	if err != nil || len(rows) != 4 || len(series) != 4 || rows[0].Fingerprint == rows[2].Fingerprint {
		t.Fatalf("%d %d %v", len(rows), len(series), err)
	}
	if validateBuckets(100, []float64{1}, []uint64{1, 1}) == nil || validateBuckets(2, []float64{1}, []uint64{1, 1}) != nil {
		t.Fatal("histogram totals")
	}
}
