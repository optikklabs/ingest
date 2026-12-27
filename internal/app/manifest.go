package app

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	logspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"

	"github.com/optikklabs/ingest/internal/config"
	"github.com/optikklabs/ingest/internal/infra/auth"
	kafkainfra "github.com/optikklabs/ingest/internal/infra/kafka"
	"github.com/optikklabs/ingest/internal/infra/otlphttp"
	"github.com/optikklabs/ingest/internal/ingestion/core"
	ingestionstats "github.com/optikklabs/ingest/internal/ingestion/ingestionstats"
	statsschema "github.com/optikklabs/ingest/internal/ingestion/ingestionstats/schema"
	llmscores "github.com/optikklabs/ingest/internal/ingestion/llmscores"
	llmscoresschema "github.com/optikklabs/ingest/internal/ingestion/llmscores/schema"
	logsignal "github.com/optikklabs/ingest/internal/ingestion/logs"
	logsschema "github.com/optikklabs/ingest/internal/ingestion/logs/schema"
	metricsignal "github.com/optikklabs/ingest/internal/ingestion/metrics"
	metricsschema "github.com/optikklabs/ingest/internal/ingestion/metrics/schema"
	metricseries "github.com/optikklabs/ingest/internal/ingestion/metricseries"
	metricseriesschema "github.com/optikklabs/ingest/internal/ingestion/metricseries/schema"
	spansignal "github.com/optikklabs/ingest/internal/ingestion/spans"
	spansschema "github.com/optikklabs/ingest/internal/ingestion/spans/schema"
)

type ingestBundle struct {
	modules         []Module
	scoresProducer  *core.Producer[*llmscoresschema.ScoreRow]
	producerClient  *kgo.Client
	consumerClients []*kgo.Client
	lagPollers      []*kafkainfra.LagPoller
	consumers       []func(context.Context)
	closers         []func()
}

type otlpModule struct {
	registerGRPC func(*grpc.Server)
	httpPath     string
	httpHandler  func(auth.TenantResolver) http.HandlerFunc
}

func (m *otlpModule) RegisterGRPC(srv *grpc.Server) { m.registerGRPC(srv) }

func (m *otlpModule) RegisterOTLPHTTP(mux *http.ServeMux, resolver auth.TenantResolver) {
	mux.Handle(m.httpPath, m.httpHandler(resolver))
}

type signalWiring struct {
	signal string
	cfg    config.SignalConfig
	wire   func(signalWireInput) (Module, func(context.Context))
}

type signalWireInput struct {
	signal                string
	topicPrefix           string
	ingestTopic, dlqTopic string
	producerBase          *kafkainfra.Producer
	scoresProducer        *core.Producer[*llmscoresschema.ScoreRow]
	consumer              *kafkainfra.Consumer
	ch                    clickhouse.Conn
	sidePublishQueueSize  int
	sidePublishWorkers    int
	stats                 ingestionstats.Recorder
	registerCloser        func(func())
}

func newStatsProducer(topicPrefix string, producerBase *kafkainfra.Producer) *core.Producer[*statsschema.StatRow] {
	return core.NewProducer[*statsschema.StatRow](kafkainfra.IngestTopic(topicPrefix, kafkainfra.SignalIngestionStats), producerBase)
}

// fingerprintKey spreads metric rows across partitions; tenant keying would
// funnel a whole tenant through one partition and cap it at one consumer.
func fingerprintKey(fingerprint uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, fingerprint)
}

func insertConsumer[T core.Row](c *kafkainfra.Consumer, signal string, writer core.Writer[T], dlq *core.DLQ, newRow func() T) func(context.Context) {
	handle := core.NewInsertHandler(signal, writer, dlq, newRow)
	return func(ctx context.Context) { c.Run(ctx, handle) }
}

func newRow[T any]() *T { return new(T) }

func wireSpans(in signalWireInput) (Module, func(context.Context)) {
	// Trace-keyed so a whole trace stays on one partition while a tenant's
	// volume spreads across all of them.
	producer := core.NewProducer[*spansschema.Row](in.ingestTopic, in.producerBase).
		WithKeyFunc(func(r *spansschema.Row) []byte { return []byte(r.GetTraceId()) })

	scoresPublisher := core.NewAsyncPublisher(in.scoresProducer, kafkainfra.SignalSpans, kafkainfra.SignalLLMScores, in.sidePublishQueueSize, in.sidePublishWorkers)
	in.registerCloser(scoresPublisher.Close)

	dlq := core.NewDLQ(in.producerBase, in.dlqTopic, kafkainfra.SignalSpans)
	consumer := insertConsumer(in.consumer, kafkainfra.SignalSpans, spansignal.NewClickHouseWriter(in.ch), dlq, newRow[spansschema.Row])
	handler := spansignal.NewHandler(producer, scoresPublisher, in.stats)
	mod := &otlpModule{
		registerGRPC: func(s *grpc.Server) { tracepb.RegisterTraceServiceServer(s, handler) },
		httpPath:     "/v1/traces",
		httpHandler: func(r auth.TenantResolver) http.HandlerFunc {
			return otlphttp.Export(r, newRow[tracepb.ExportTraceServiceRequest], handler.Export)
		},
	}
	return mod, consumer
}

func wireLogs(in signalWireInput) (Module, func(context.Context)) {
	producer := core.NewProducer[*logsschema.Row](in.ingestTopic, in.producerBase).
		WithKeyFunc(func(r *logsschema.Row) []byte { return []byte(r.GetLogId()) })

	dlq := core.NewDLQ(in.producerBase, in.dlqTopic, kafkainfra.SignalLogs)
	consumer := insertConsumer(in.consumer, kafkainfra.SignalLogs, logsignal.NewClickHouseWriter(in.ch), dlq, newRow[logsschema.Row])
	handler := logsignal.NewHandler(producer, in.stats)
	mod := &otlpModule{
		registerGRPC: func(s *grpc.Server) { logspb.RegisterLogsServiceServer(s, handler) },
		httpPath:     "/v1/logs",
		httpHandler: func(r auth.TenantResolver) http.HandlerFunc {
			return otlphttp.Export(r, newRow[logspb.ExportLogsServiceRequest], handler.Export)
		},
	}
	return mod, consumer
}

func wireMetrics(seriesDedup *metricseries.Dedup) func(signalWireInput) (Module, func(context.Context)) {
	return func(in signalWireInput) (Module, func(context.Context)) {
		metricsProducer := core.NewProducer[*metricsschema.Row](in.ingestTopic, in.producerBase).
			WithKeyFunc(func(r *metricsschema.Row) []byte { return fingerprintKey(r.GetFingerprint()) })
		seriesTopic := kafkainfra.IngestTopic(in.topicPrefix, kafkainfra.SignalMetricSeries)
		seriesProducer := core.NewProducer[*metricseriesschema.SeriesRow](seriesTopic, in.producerBase).
			WithKeyFunc(func(r *metricseriesschema.SeriesRow) []byte { return fingerprintKey(r.GetFingerprint()) })

		dlq := core.NewDLQ(in.producerBase, in.dlqTopic, kafkainfra.SignalMetrics)
		consumer := insertConsumer(in.consumer, kafkainfra.SignalMetrics, metricsignal.NewClickHouseWriter(in.ch), dlq, newRow[metricsschema.Row])
		handler := metricsignal.NewHandler(metricsProducer, seriesProducer, seriesDedup, in.stats)
		mod := &otlpModule{
			registerGRPC: func(s *grpc.Server) { metricspb.RegisterMetricsServiceServer(s, handler) },
			httpPath:     "/v1/metrics",
			httpHandler: func(r auth.TenantResolver) http.HandlerFunc {
				return otlphttp.Export(r, newRow[metricspb.ExportMetricsServiceRequest], handler.Export)
			},
		}
		return mod, consumer
	}
}

func insertOnly[T core.Row](
	newWriter func(clickhouse.Conn) *core.ClickHouseWriter[T],
	newRowFn func() T,
) func(signalWireInput) (Module, func(context.Context)) {
	return func(in signalWireInput) (Module, func(context.Context)) {
		dlq := core.NewDLQ(in.producerBase, in.dlqTopic, in.signal)
		return nil, insertConsumer(in.consumer, in.signal, newWriter(in.ch), dlq, newRowFn)
	}
}

func ingestTopicSpecs(wirings []signalWiring, topicPrefix, dlqPrefix string, dlqRetentionHours int) []kafkainfra.TopicSpec {
	specs := make([]kafkainfra.TopicSpec, 0, len(wirings)*2)
	for _, w := range wirings {
		specs = append(specs,
			kafkainfra.TopicSpec{Name: kafkainfra.IngestTopic(topicPrefix, w.signal), Partitions: int32(w.cfg.Partitions), Replicas: int16(w.cfg.Replicas), RetentionHours: w.cfg.RetentionHours},
			kafkainfra.TopicSpec{Name: kafkainfra.DLQTopic(dlqPrefix, w.signal), Partitions: int32(w.cfg.Partitions), Replicas: int16(w.cfg.Replicas), RetentionHours: dlqRetentionHours},
		)
	}
	return specs
}

func buildIngest(cfg config.Config, ch clickhouse.Conn) (ingestBundle, error) {
	brokers := cfg.KafkaBrokers()
	topicPrefix := cfg.KafkaTopicPrefix()
	dlqPrefix := cfg.KafkaDLQPrefix()

	wirings := []signalWiring{
		{signal: kafkainfra.SignalSpans, cfg: cfg.IngestSignal(kafkainfra.SignalSpans), wire: wireSpans},
		{signal: kafkainfra.SignalLogs, cfg: cfg.IngestSignal(kafkainfra.SignalLogs), wire: wireLogs},
		{signal: kafkainfra.SignalMetrics, cfg: cfg.IngestSignal(kafkainfra.SignalMetrics), wire: wireMetrics(metricseries.NewDedup(cfg.SeriesDedupSize(), cfg.SeriesRepublishInterval()))},
		{signal: kafkainfra.SignalMetricSeries, cfg: cfg.IngestSignal(kafkainfra.SignalMetricSeries), wire: insertOnly(metricseries.NewClickHouseWriter, newRow[metricseriesschema.SeriesRow])},
		{signal: kafkainfra.SignalIngestionStats, cfg: cfg.IngestSignal(kafkainfra.SignalIngestionStats), wire: insertOnly(ingestionstats.NewClickHouseWriter, newRow[statsschema.StatRow])},
		{signal: kafkainfra.SignalLLMScores, cfg: cfg.IngestSignal(kafkainfra.SignalLLMScores), wire: insertOnly(llmscores.NewClickHouseWriter, newRow[llmscoresschema.ScoreRow])},
	}

	kcfg := kafkainfra.Config{
		Brokers:                brokers,
		LingerMs:               cfg.KafkaLingerMs(),
		BatchMaxBytes:          cfg.KafkaBatchMaxBytes(),
		FetchMaxBytes:          cfg.KafkaFetchMaxBytes(),
		FetchMaxPartitionBytes: cfg.KafkaFetchMaxPartitionBytes(),
		Compression:            cfg.KafkaCompression(),
	}

	producerClient, err := kafkainfra.NewProducerClient(kcfg)
	if err != nil {
		return ingestBundle{}, fmt.Errorf("kafka producer client: %w", err)
	}
	ensureCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := kafkainfra.EnsureTopics(ensureCtx, producerClient, ingestTopicSpecs(wirings, topicPrefix, dlqPrefix, cfg.KafkaDLQRetentionHours())); err != nil {
		producerClient.Close()
		return ingestBundle{}, err
	}
	slog.Info("kafka producer client connected", slog.Any("brokers", brokers))
	producerBase := kafkainfra.NewProducer(producerClient)
	scoresTopic := kafkainfra.IngestTopic(topicPrefix, kafkainfra.SignalLLMScores)
	scoresProducer := core.NewProducer[*llmscoresschema.ScoreRow](scoresTopic, producerBase).
		WithKeyFunc(func(r *llmscoresschema.ScoreRow) []byte { return []byte(r.GetTraceId()) })
	stats := ingestionstats.NewHourlyRecorder(newStatsProducer(topicPrefix, producerBase), cfg.StatsFlushInterval())

	b := ingestBundle{
		scoresProducer:  scoresProducer,
		producerClient:  producerClient,
		modules:         make([]Module, 0, len(wirings)),
		consumerClients: make([]*kgo.Client, 0, len(wirings)),
		lagPollers:      make([]*kafkainfra.LagPoller, 0, len(wirings)),
		consumers:       make([]func(context.Context), 0, len(wirings)),
	}
	b.closers = append(b.closers, stats.Close)
	closeOnErr := func() {
		for _, c := range b.consumerClients {
			c.Close()
		}
		for _, closeFn := range b.closers {
			closeFn()
		}
		producerClient.Close()
	}

	for _, w := range wirings {
		ingestTopic := kafkainfra.IngestTopic(topicPrefix, w.signal)
		client, err := kafkainfra.NewConsumerClient(kcfg, w.cfg.ConsumerGroup, ingestTopic)
		if err != nil {
			closeOnErr()
			return ingestBundle{}, fmt.Errorf("kafka %s consumer: %w", w.signal, err)
		}
		b.consumerClients = append(b.consumerClients, client)
		b.lagPollers = append(b.lagPollers, kafkainfra.NewLagPoller(client, w.cfg.ConsumerGroup, ingestTopic))

		mod, consumer := w.wire(signalWireInput{
			signal:               w.signal,
			topicPrefix:          topicPrefix,
			ingestTopic:          ingestTopic,
			dlqTopic:             kafkainfra.DLQTopic(dlqPrefix, w.signal),
			producerBase:         producerBase,
			scoresProducer:       scoresProducer,
			consumer:             kafkainfra.NewConsumer(client, cfg.KafkaConsumerMaxPollRecords(), cfg.KafkaConsumerInsertWorkers(), w.signal),
			ch:                   ch,
			sidePublishQueueSize: cfg.SidePublishQueueSize(),
			sidePublishWorkers:   cfg.SidePublishWorkers(),
			registerCloser:       func(f func()) { b.closers = append(b.closers, f) },
			stats:                stats,
		})
		if mod != nil {
			b.modules = append(b.modules, mod)
		}
		b.consumers = append(b.consumers, consumer)
	}

	return b, nil
}
