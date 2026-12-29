package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/optikklabs/ingest/internal/infra/metrics"
)

type hooks struct {
	group string
	topic string
}

var (
	_ kgo.HookProduceRecordUnbuffered = (*hooks)(nil)
	_ kgo.HookFetchRecordUnbuffered   = (*hooks)(nil)
	_ kgo.HookBrokerConnect           = (*hooks)(nil)
	_ kgo.HookGroupManageError        = (*hooks)(nil)
)

func WithHooks(group, topic string) kgo.Opt {
	return kgo.WithHooks(hooks{group: group, topic: topic})
}

func isDLQRecord(r *kgo.Record) bool {
	return slices.ContainsFunc(r.Headers, func(h kgo.RecordHeader) bool { return h.Key == "x-dlq-signal" })
}

func (hooks) OnProduceRecordUnbuffered(r *kgo.Record, err error) {
	if !r.Timestamp.IsZero() {
		metrics.KafkaProduceDuration.WithLabelValues(r.Topic).Observe(time.Since(r.Timestamp).Seconds())
	}
	if err != nil {
		slog.Debug("kafka produce failed", slog.String("topic", r.Topic), slog.Any("error", err))
	}
	// DLQ publishes carry x-dlq-signal and already report via dlq_records_total.
	if isDLQRecord(r) {
		return
	}
	signal := signalFromTopic(r.Topic)
	result := "ok"
	if err != nil {
		result = "err"
	}
	metrics.IngestRecordsTotal.WithLabelValues(signal, result).Inc()
	metrics.IngestRecordBytes.WithLabelValues(signal).Add(float64(len(r.Value)))
}

func (hooks) OnFetchRecordUnbuffered(r *kgo.Record, polled bool) {
	if !polled {
		metrics.DiscardedRecordsTotal.WithLabelValues(signalFromTopic(r.Topic)).Inc()
		return
	}
	metrics.ConsumedRecordsTotal.WithLabelValues(signalFromTopic(r.Topic)).Inc()
}

func (hooks) OnBrokerConnect(meta kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	host := net.JoinHostPort(meta.Host, strconv.Itoa(int(meta.Port)))
	result := "ok"
	if err != nil {
		result = "err"
		slog.Warn("kafka broker connect failed",
			slog.String("host", host),
			slog.Any("error", err),
		)
	}
	metrics.KafkaBrokerConnects.WithLabelValues(result).Inc()
}

func (h hooks) OnGroupManageError(err error) {
	if err == nil {
		return
	}
	metrics.KafkaRebalances.WithLabelValues("manage_error").Inc()
	slog.Warn("kafka group manage error",
		slog.String("group", h.group),
		slog.String("topic", h.topic),
		slog.String("signal", signalFromTopic(h.topic)),
		slog.Any("error", err),
	)
}

func signalFromTopic(topic string) string {
	if i := strings.LastIndexByte(topic, '.'); i >= 0 && slices.Contains(AllSignals, topic[i+1:]) {
		return topic[i+1:]
	}
	return "unknown"
}

type LagPoller struct {
	client   *kgo.Client
	groupID  string
	topic    string
	interval time.Duration
}

func NewLagPoller(client *kgo.Client, groupID, topic string) *LagPoller {
	return &LagPoller{client: client, groupID: groupID, topic: topic, interval: 15 * time.Second}
}

func (p *LagPoller) Run(ctx context.Context) {
	tick := time.NewTicker(p.interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			p.sample(ctx)
		}
	}
}

func (p *LagPoller) sample(ctx context.Context) {
	lag, err := fetchGroupLag(ctx, p.client, p.groupID, p.topic)
	if err != nil {
		slog.DebugContext(ctx, "kafka lag poll failed",
			slog.String("group", p.groupID),
			slog.String("topic", p.topic),
			slog.Any("error", err),
		)
		return
	}
	for k, delta := range lag {
		metrics.KafkaConsumerLag.
			WithLabelValues(k.topic, strconv.Itoa(int(k.partition)), p.groupID).
			Set(float64(delta))
	}
}

type partKey struct {
	topic     string
	partition int32
}

func fetchGroupLag(ctx context.Context, client *kgo.Client, groupID, topic string) (map[partKey]int64, error) {
	adm := kadm.NewClient(client)
	endOffsets, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("list-offsets: %w", err)
	}
	committedOffsets, err := adm.FetchOffsets(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("offset-fetch: %w", err)
	}
	topicEnds, ok := endOffsets[topic]
	if !ok {
		return nil, nil
	}
	partitions := make([]int32, 0, len(topicEnds))
	end := make(map[int32]int64, len(topicEnds))
	committed := make(map[int32]int64, len(topicEnds))
	for pid, lo := range topicEnds {
		if lo.Err != nil || pid < 0 {
			continue
		}
		partitions = append(partitions, pid)
		end[pid] = lo.Offset
		if co, found := committedOffsets.Lookup(topic, pid); found && co.Err == nil {
			committed[pid] = co.At
		} else {
			committed[pid] = -1
		}
	}
	return diffLag(topic, partitions, committed, end), nil
}

func diffLag(topic string, partitions []int32, committed, end map[int32]int64) map[partKey]int64 {
	out := make(map[partKey]int64, len(partitions))
	for _, p := range partitions {
		endOff, ok := end[p]
		if !ok {
			continue
		}
		commOff := committed[p]
		lag := endOff - commOff
		if commOff < 0 {
			lag = endOff
		}
		if lag < 0 {
			lag = 0
		}
		out[partKey{topic: topic, partition: p}] = lag
	}
	return out
}
