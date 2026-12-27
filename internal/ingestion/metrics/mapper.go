package metrics

import (
	"errors"
	"fmt"
	"math"
	"strings"

	metricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricsdatapb "go.opentelemetry.io/proto/otlp/metrics/v1"

	obsmetrics "github.com/optikklabs/ingest/internal/infra/metrics"
	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats"
	"github.com/optikklabs/ingest/internal/ingestion/metrics/schema"
	"github.com/optikklabs/ingest/internal/ingestion/metricseries"
	seriesschema "github.com/optikklabs/ingest/internal/ingestion/metricseries/schema"
	"github.com/optikklabs/ingest/internal/shared/fingerprint"
	"github.com/optikklabs/ingest/internal/shared/otlp"
)

type rowHeader struct {
	tenantID uint32
	resMap   map[string]string
	scope    map[string]string
	resource fingerprint.ResourceDimensions

	hostResAttrs map[string]string
}

var hostResourceAttrKeys = map[string]struct{}{
	"k8s.node.name":    {},
	"k8s.cluster.name": {},
	"aws.region":       {},
}

func hostResourceAttrs(resMap map[string]string) map[string]string {
	var out map[string]string
	for k, v := range resMap {
		_, keep := hostResourceAttrKeys[k]
		if !keep {
			keep = strings.HasPrefix(k, "os.") ||
				strings.HasPrefix(k, "host.") ||
				strings.HasPrefix(k, "cloud.")
		}
		if !keep {
			continue
		}
		if out == nil {
			out = make(map[string]string)
		}
		out[k] = v
	}
	return out
}

func mapRequest(tenantID int64, req *metricspb.ExportMetricsServiceRequest) ([]*schema.Row, []*seriesschema.SeriesRow, []ingestionstats.ResourceUsage, error) {
	acc := &rowAccumulator{seen: make(map[metricseries.Identity]struct{})}
	usage := make([]ingestionstats.ResourceUsage, 0, len(req.GetResourceMetrics()))
	for _, rm := range req.GetResourceMetrics() {
		var resAttrs []*commonpb.KeyValue
		if rm.Resource != nil {
			resAttrs = rm.Resource.Attributes
		}
		resMap := otlp.AttrsToMap(resAttrs)
		hdr := rowHeader{
			tenantID:     uint32(tenantID),
			resMap:       resMap,
			resource:     fingerprint.ResolveResource(resMap),
			hostResAttrs: hostResourceAttrs(resMap),
		}
		before := len(acc.rows)
		for _, sm := range rm.GetScopeMetrics() {
			scope := sm.GetScope()
			hdr.scope = map[string]string{"name": scope.GetName(), "version": scope.GetVersion(), "schema_url": sm.GetSchemaUrl()}
			for k, v := range otlp.AttrsToMap(scope.GetAttributes()) {
				hdr.scope["attribute."+k] = v
			}
			for _, m := range sm.GetMetrics() {
				if err := appendMetric(acc, hdr, m); err != nil {
					return nil, nil, nil, err
				}
			}
		}
		if n := len(acc.rows) - before; n > 0 {
			usage = append(usage, ingestionstats.ResourceUsage{Service: hdr.resource.Service, Environment: hdr.resource.Environment, Records: uint64(n)})
		}
	}
	return acc.rows, acc.series, usage, nil
}

type rowAccumulator struct {
	rows   []*schema.Row
	series []*seriesschema.SeriesRow
	seen   map[metricseries.Identity]struct{}
}

func (a *rowAccumulator) add(row *schema.Row, series *seriesschema.SeriesRow) {
	a.rows = append(a.rows, row)
	fp := series.GetFingerprint()
	if fp == 0 {
		return
	}
	key := metricseries.Key(series)
	if _, ok := a.seen[key]; ok {
		return
	}
	a.seen[key] = struct{}{}
	a.series = append(a.series, series)
}

func appendMetric(acc *rowAccumulator, hdr rowHeader, m *metricsdatapb.Metric) error {
	switch data := m.Data.(type) {
	case *metricsdatapb.Metric_Gauge:
		for _, dp := range data.Gauge.GetDataPoints() {
			if dp.GetFlags()&uint32(metricsdatapb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0 {
				continue
			}
			if !otlp.ValidTimestamp(dp.GetTimeUnixNano()) {
				return fmt.Errorf("metric %q: timestamp must be positive signed Unix nanoseconds", m.GetName())
			}
			if err := acc.addNumber(hdr, m, "Gauge", "Unspecified", false, dp); err != nil {
				return err
			}
		}
	case *metricsdatapb.Metric_Sum:
		temp := temporalityString(data.Sum.GetAggregationTemporality())
		for _, dp := range data.Sum.GetDataPoints() {
			if dp.GetFlags()&uint32(metricsdatapb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0 {
				continue
			}
			if !otlp.ValidTimestamp(dp.GetTimeUnixNano()) {
				return fmt.Errorf("metric %q: timestamp must be positive signed Unix nanoseconds", m.GetName())
			}
			if err := acc.addNumber(hdr, m, "Sum", temp, data.Sum.GetIsMonotonic(), dp); err != nil {
				return err
			}
		}
	case *metricsdatapb.Metric_Histogram:
		temp := temporalityString(data.Histogram.GetAggregationTemporality())
		for _, dp := range data.Histogram.GetDataPoints() {
			if dp.GetFlags()&uint32(metricsdatapb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0 {
				continue
			}
			if !otlp.ValidTimestamp(dp.GetTimeUnixNano()) {
				return fmt.Errorf("metric %q: timestamp must be positive signed Unix nanoseconds", m.GetName())
			}
			if err := validateBuckets(dp.GetCount(), dp.GetExplicitBounds(), dp.GetBucketCounts()); err != nil {
				return fmt.Errorf("metric %q: %w", m.GetName(), err)
			}
			acc.add(histogramRow(hdr, m, temp, dp))
		}
	case *metricsdatapb.Metric_ExponentialHistogram:
		temp := temporalityString(data.ExponentialHistogram.GetAggregationTemporality())
		for _, dp := range data.ExponentialHistogram.GetDataPoints() {
			if dp.GetFlags()&uint32(metricsdatapb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0 {
				continue
			}
			if !otlp.ValidTimestamp(dp.GetTimeUnixNano()) {
				return fmt.Errorf("metric %q: timestamp must be positive signed Unix nanoseconds", m.GetName())
			}
			row, series, err := expHistogramRow(hdr, m, temp, dp)
			if err != nil {
				return err
			}
			acc.add(row, series)
		}
	case *metricsdatapb.Metric_Summary:
		for _, dp := range data.Summary.GetDataPoints() {
			if dp.GetFlags()&uint32(metricsdatapb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0 {
				continue
			}
			if !otlp.ValidTimestamp(dp.GetTimeUnixNano()) {
				return fmt.Errorf("metric %q: timestamp must be positive signed Unix nanoseconds", m.GetName())
			}
			acc.add(summaryRow(hdr, m, dp))
		}
	default:
		obsmetrics.MapperUnsupportedType.WithLabelValues("metrics").Inc()
		return fmt.Errorf("metric %q: unsupported data type %T", m.GetName(), m.Data)
	}
	return nil
}

func (a *rowAccumulator) addNumber(hdr rowHeader, m *metricsdatapb.Metric, metricType, temporality string, isMono bool, dp *metricsdatapb.NumberDataPoint) error {
	val, err := numberValue(m.GetName(), dp)
	if err != nil {
		return err
	}
	a.add(scalarRow(hdr, m, m.GetName(), metricType, temporality, isMono, int64(dp.GetTimeUnixNano()), otlp.AttrsToMap(dp.GetAttributes()), val))
	return nil
}

func histogramRow(hdr rowHeader, m *metricsdatapb.Metric, temporality string, dp *metricsdatapb.HistogramDataPoint) (*schema.Row, *seriesschema.SeriesRow) {
	tsNs := int64(dp.GetTimeUnixNano())
	attrs := otlp.AttrsToMap(dp.GetAttributes())
	row, series := scalarRow(hdr, m, m.GetName(), "Histogram", temporality, false, tsNs, attrs, 0)
	// NaN propagates missing sums through additive rollups. Never expose it as JSON.
	row.HistSum = math.NaN()
	if dp.Sum != nil {
		row.HistSum = *dp.Sum
	}
	row.HistCount = dp.GetCount()
	row.HistBuckets = dp.GetExplicitBounds()
	row.HistCounts = dp.GetBucketCounts()
	return row, series
}

func expHistogramRow(hdr rowHeader, m *metricsdatapb.Metric, temporality string, dp *metricsdatapb.ExponentialHistogramDataPoint) (*schema.Row, *seriesschema.SeriesRow, error) {
	bounds, counts, err := expBucketsToExplicit(m.GetName(), dp)
	if err != nil {
		return nil, nil, err
	}
	tsNs := int64(dp.GetTimeUnixNano())
	attrs := otlp.AttrsToMap(dp.GetAttributes())
	row, series := scalarRow(hdr, m, m.GetName(), "ExponentialHistogram", temporality, false, tsNs, attrs, 0)
	// NaN propagates missing sums through additive rollups. Never expose it as JSON.
	row.HistSum = math.NaN()
	if dp.Sum != nil {
		row.HistSum = *dp.Sum
	}
	row.HistCount = dp.GetCount()
	if err := validateBuckets(dp.GetCount(), bounds, counts); err != nil {
		return nil, nil, fmt.Errorf("metric %q: %w", m.GetName(), err)
	}
	row.HistBuckets, row.HistCounts = bounds, counts
	return row, series, nil
}

func expBucketsToExplicit(metricName string, dp *metricsdatapb.ExponentialHistogramDataPoint) ([]float64, []uint64, error) {
	if len(dp.GetNegative().GetBucketCounts()) > 0 {
		return nil, nil, fmt.Errorf("metric %q: negative exponential histogram buckets are not supported", metricName)
	}
	counts := dp.GetPositive().GetBucketCounts()
	if len(counts) == 0 {
		if dp.GetZeroCount() > 0 {
			return []float64{dp.GetZeroThreshold()}, []uint64{dp.GetZeroCount(), 0}, nil
		}
		return nil, nil, nil
	}
	base := math.Pow(2, math.Pow(2, float64(-dp.GetScale())))
	offset := int(dp.GetPositive().GetOffset())
	bounds := make([]float64, 0, len(counts)+1)
	out := make([]uint64, 0, len(counts)+2)

	bounds = append(bounds, math.Pow(base, float64(offset)))
	out = append(out, dp.GetZeroCount())
	for i, c := range counts {
		bounds = append(bounds, math.Pow(base, float64(offset+i+1)))
		out = append(out, c)
	}
	out = append(out, 0)
	return bounds, out, nil
}

func summaryRow(hdr rowHeader, m *metricsdatapb.Metric, dp *metricsdatapb.SummaryDataPoint) (*schema.Row, *seriesschema.SeriesRow) {
	tsNs := int64(dp.GetTimeUnixNano())
	attrs := otlp.AttrsToMap(dp.GetAttributes())
	row, series := scalarRow(hdr, m, m.GetName(), "Summary", "Cumulative", false, tsNs, attrs, 0)
	row.HistSum = dp.GetSum()
	row.HistCount = dp.GetCount()
	qs := dp.GetQuantileValues()
	row.SummaryQuantiles = make([]float64, 0, len(qs))
	row.SummaryValues = make([]float64, 0, len(qs))
	for _, q := range qs {
		row.SummaryQuantiles = append(row.SummaryQuantiles, q.GetQuantile())
		row.SummaryValues = append(row.SummaryValues, q.GetValue())
	}
	return row, series
}

func scalarRow(
	hdr rowHeader, m *metricsdatapb.Metric, name string,
	metricType, temporality string, isMonotonic bool,
	tsNs int64, attrs map[string]string,
	value float64,
) (*schema.Row, *seriesschema.SeriesRow) {
	normalizeAttrs(name, attrs)
	fp := fingerprint.SeriesHash(name, temporality, hdr.resMap, attrs, fingerprint.MetricDescriptor{Type: metricType, Unit: m.GetUnit(), Monotonic: isMonotonic, Scope: hdr.scope})
	for k, v := range hdr.scope {
		if v != "" {
			attrs["otel.scope."+k] = v
		}
	}
	cloudRegion := hdr.resMap["cloud.region"]
	if cloudRegion == "" {
		cloudRegion = hdr.resMap["aws.region"]
	}
	row := &schema.Row{
		TenantId:    hdr.tenantID,
		MetricName:  name,
		Temporality: temporality,
		Fingerprint: fp,
		TimestampNs: tsNs,
		Value:       value,

		Service:      hdr.resource.Service,
		Host:         hdr.resource.Host,
		Pod:          hdr.resource.Pod,
		Container:    hdr.resource.Container,
		K8SNamespace: hdr.resource.Namespace,
		Environment:  hdr.resource.Environment,

		Attributes: attrs,

		// cloud.*/k8s.node.name are resource attributes, not datapoint ones.
		CloudProvider: hdr.resMap["cloud.provider"],
		CloudAccount:  hdr.resMap["cloud.account.id"],
		CloudRegion:   cloudRegion,
		CloudPlatform: hdr.resMap["cloud.platform"],
		K8SNode:       hdr.resMap["k8s.node.name"],
	}
	series := &seriesschema.SeriesRow{
		TenantId:     hdr.tenantID,
		Fingerprint:  fp,
		TimestampNs:  tsNs,
		MetricName:   name,
		MetricType:   metricType,
		Temporality:  temporality,
		IsMonotonic:  isMonotonic,
		Unit:         m.GetUnit(),
		Description:  m.GetDescription(),
		Service:      hdr.resource.Service,
		Host:         hdr.resource.Host,
		Environment:  hdr.resource.Environment,
		K8SNamespace: hdr.resource.Namespace,
		Pod:          hdr.resource.Pod,
		Container:    hdr.resource.Container,
		Attributes:   attrs,

		ResourceAttributes: hdr.hostResAttrs,
	}
	return row, series
}

func temporalityString(t metricsdatapb.AggregationTemporality) string {
	switch t {
	case metricsdatapb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA:
		return "Delta"
	case metricsdatapb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE:
		return "Cumulative"
	default:
		return "Unspecified"
	}
}

func numberValue(metricName string, dp *metricsdatapb.NumberDataPoint) (float64, error) {
	switch v := dp.Value.(type) {
	case *metricsdatapb.NumberDataPoint_AsDouble:
		return v.AsDouble, nil
	case *metricsdatapb.NumberDataPoint_AsInt:
		return float64(v.AsInt), nil
	default:
		return 0, fmt.Errorf("metric %q: number datapoint is missing a value", metricName)
	}
}

func validateBuckets(count uint64, bounds []float64, counts []uint64) error {
	if len(counts) == 0 && len(bounds) == 0 {
		return nil
	}
	if len(counts) != len(bounds)+1 {
		return errors.New("invalid bucket shape")
	}
	prev := math.Inf(-1)
	for _, b := range bounds {
		if math.IsNaN(b) || math.IsInf(b, 0) || b <= prev {
			return errors.New("invalid bucket bounds")
		}
		prev = b
	}
	for _, n := range counts {
		if n > count {
			return errors.New("bucket counts exceed total")
		}
		count -= n
	}
	if count != 0 {
		return errors.New("bucket counts below total")
	}
	return nil
}
