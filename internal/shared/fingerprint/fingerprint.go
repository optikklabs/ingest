package fingerprint

import "strconv"

type MetricDescriptor struct {
	Type, Unit string
	Monotonic  bool
	Scope      map[string]string
}

// highCardinalityKeys are attribute keys excluded from series identity to cap
// cardinality, mirroring collector-side label drops. Dropping a key collapses
// series that differ only by it, so their rollup values merge.
var highCardinalityKeys = map[string]struct{}{
	"k8s.pod.uid":        {},
	"k8s.replicaset.uid": {},
	"container.id":       {},
	"process.pid":        {},
}

// SeriesHash is the full time-series identity for metrics: resource, scope and
// point attributes occupy separate namespaces (high-cardinality keys dropped),
// plus the metric descriptor, name and temporality.
// Fingerprints persist in metrics_series, so the bytes must never change.
func SeriesHash(metricName, temporality string, resAttrs, dpAttrs map[string]string, descriptor MetricDescriptor) uint64 {
	merged := make(map[string]string, len(resAttrs)+len(dpAttrs)+5)
	for k, v := range resAttrs {
		if _, drop := highCardinalityKeys[k]; !drop {
			merged["resource:"+k] = v
		}
	}
	for k, v := range descriptor.Scope {
		merged["scope:"+k] = v
	}
	for k, v := range dpAttrs {
		if _, drop := highCardinalityKeys[k]; !drop {
			merged["point:"+k] = v
		}
	}
	merged["__temporality__"] = temporality
	merged["__name__"] = metricName

	merged["__type__"] = descriptor.Type
	merged["__unit__"] = descriptor.Unit
	merged["__monotonic__"] = strconv.FormatBool(descriptor.Monotonic)
	return FingerprintHash(merged)
}
