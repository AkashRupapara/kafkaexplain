package explain

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/kafkaexporter"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/collector/client"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// ErrNotSimulated means the config needs something this tool cannot run.
var ErrNotSimulated = errors.New("not simulated")

// redacted replaces record_headers values, which the exporter treats as sensitive.
const redacted = "[REDACTED]"

const maxSimulatedFlush = 100 * time.Millisecond

// Message is one Kafka record written by the exporter.
type Message struct {
	Topic     string   `json:"topic"`
	Partition int32    `json:"partition"`
	Key       string   `json:"key,omitempty"`
	Items     int      `json:"items"` // -1 when the encoding can't be counted
	Bytes     int      `json:"bytes"`
	Headers   []Header `json:"headers,omitempty"`
}

// Header is one Kafka record header. Names can repeat.
type Header struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Simulation is the outcome of sending one sample request.
type Simulation struct {
	SampleItems int       `json:"sample_items"`
	Messages    []Message `json:"messages"`
}

// Simulate runs the real exporter against an in-process fake Kafka and returns
// the records it wrote for one sample request. It never contacts the brokers in
// cfg, and removes auth, TLS and persistent storage first.
func Simulate(ctx context.Context, original *kafkaexporter.Config, signal string) (*Simulation, error) {
	sc := signalConfig(original, signal)
	switch {
	case signal != "logs" && signal != "metrics" && signal != "traces":
		return nil, fmt.Errorf("%w: %s are not supported yet", ErrNotSimulated, signal)
	case !slices.Contains(builtinEncodings[signal], sc.Encoding):
		return nil, fmt.Errorf("%w: encoding %q is an extension", ErrNotSimulated, sc.Encoding)
	case original.RecordPartitioner.Extension != nil:
		return nil, fmt.Errorf("%w: record_partitioner is an extension", ErrNotSimulated)
	}

	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.DefaultNumPartitions(6), kfake.AllowAutoTopicCreation())
	if err != nil {
		return nil, fmt.Errorf("start fake kafka: %w", err)
	}
	defer cluster.Close()
	cfg := sandbox(original, cluster.ListenAddrs())

	core, logs := observer.New(zapcore.ErrorLevel)
	send, stop, items, err := startExporter(ctx, cfg, signal, zap.New(core))
	if err != nil {
		return nil, err
	}
	stopped := false
	defer func() {
		if !stopped {
			_ = stop(ctx)
		}
	}()

	reader, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	admin := kadm.NewClient(reader)

	ctx = withSampleMetadata(ctx, original)
	start := map[string]map[int32]int64{}
	if cfg.PartitionAwareBatching.Enabled {
		// The exporter learns partition counts from its first records, so
		// warm it up and report only what it writes afterwards.
		if err := send(ctx); err != nil {
			return nil, err
		}
		if start, err = waitUntilStable(ctx, admin); err != nil {
			return nil, err
		}
	}
	if err := send(ctx); err != nil {
		return nil, err
	}
	stopped = true
	if err := stop(ctx); err != nil { // flushes queued data
		return nil, fmt.Errorf("stop exporter: %w", err)
	}
	if entries := logs.All(); len(entries) > 0 {
		return nil, fmt.Errorf("exporter reported: %s %v", entries[0].Message, entries[0].ContextMap()["error"])
	}

	records, err := readAll(ctx, cluster.ListenAddrs(), admin, start)
	if err != nil {
		return nil, err
	}
	sim := &Simulation{SampleItems: items}
	for _, r := range records {
		m := Message{Topic: r.Topic, Partition: r.Partition, Key: printableKey(r.Key), Bytes: len(r.Value), Items: countItems(signal, sc.Encoding, r.Value)}
		for _, h := range r.Headers {
			m.Headers = append(m.Headers, Header{Name: h.Key, Value: string(h.Value)})
		}
		sim.Messages = append(sim.Messages, m)
	}
	return sim, nil
}

// sandbox copies cfg, points it at the fake cluster and removes secrets.
func sandbox(original *kafkaexporter.Config, brokers []string) *kafkaexporter.Config {
	defaults := kafkaexporter.NewFactory().CreateDefaultConfig().(*kafkaexporter.Config)
	cfg := *original
	cfg.ClientConfig = defaults.ClientConfig
	cfg.ClientConfig.Brokers = brokers
	cfg.RecordHeaders = slices.Clone(cfg.RecordHeaders)
	for i := range cfg.RecordHeaders {
		cfg.RecordHeaders[i].Value = redacted
	}
	cfg.BackOffConfig.Enabled = false
	cfg.Producer.AllowAutoTopicCreation = true
	cfg.Producer.Linger = min(cfg.Producer.Linger, maxSimulatedFlush)
	if cfg.QueueBatchConfig.HasValue() {
		queue := *cfg.QueueBatchConfig.Get()
		queue.StorageID = exporterhelper.NewDefaultQueueConfig().StorageID
		queue.WaitForResult = false
		if queue.Batch.HasValue() {
			batch := *queue.Batch.Get()
			batch.FlushTimeout = min(batch.FlushTimeout, maxSimulatedFlush)
			queue.Batch = configoptional.Some(batch)
		}
		cfg.QueueBatchConfig = configoptional.Some(queue)
	}
	return &cfg
}

type emptyHost struct{}

func (emptyHost) GetExtensions() map[component.ID]component.Component { return nil }

func startExporter(ctx context.Context, cfg *kafkaexporter.Config, signal string, logger *zap.Logger) (
	send func(context.Context) error, stop func(context.Context) error, items int, err error,
) {
	factory := kafkaexporter.NewFactory()
	set := exporter.Settings{
		ID: component.NewIDWithName(factory.Type(), "simulation"),
		TelemetrySettings: component.TelemetrySettings{
			Logger:         logger,
			TracerProvider: tracenoop.NewTracerProvider(),
			MeterProvider:  metricnoop.NewMeterProvider(),
			Resource:       pcommon.NewResource(),
		},
		BuildInfo: component.NewDefaultBuildInfo(),
	}
	var comp component.Component
	switch signal {
	case "logs":
		var e exporter.Logs
		if e, err = factory.CreateLogs(ctx, set, cfg); err == nil {
			comp, items = e, sampleLogs(cfg).LogRecordCount()
			send = func(ctx context.Context) error { return e.ConsumeLogs(ctx, sampleLogs(cfg)) }
		}
	case "metrics":
		var e exporter.Metrics
		if e, err = factory.CreateMetrics(ctx, set, cfg); err == nil {
			comp, items = e, sampleMetrics(cfg).DataPointCount()
			send = func(ctx context.Context) error { return e.ConsumeMetrics(ctx, sampleMetrics(cfg)) }
		}
	case "traces":
		var e exporter.Traces
		if e, err = factory.CreateTraces(ctx, set, cfg); err == nil {
			comp, items = e, sampleTraces(cfg).SpanCount()
			send = func(ctx context.Context) error { return e.ConsumeTraces(ctx, sampleTraces(cfg)) }
		}
	}
	if err != nil {
		return nil, nil, 0, fmt.Errorf("create exporter: %w", err)
	}
	if err := comp.Start(ctx, emptyHost{}); err != nil {
		return nil, nil, 0, fmt.Errorf("start exporter: %w", err)
	}
	return send, comp.Shutdown, items, nil
}

func endOffsets(ctx context.Context, admin *kadm.Client) (map[string]map[int32]int64, int64, error) {
	listed, err := admin.ListEndOffsets(ctx)
	if err != nil {
		return nil, 0, err
	}
	out, total := map[string]map[int32]int64{}, int64(0)
	listed.Each(func(o kadm.ListedOffset) {
		if out[o.Topic] == nil {
			out[o.Topic] = map[int32]int64{}
		}
		out[o.Topic][o.Partition] = o.Offset
		total += o.Offset
	})
	return out, total, listed.Error()
}

// waitUntilStable returns the end offsets once records have arrived and stopped arriving.
func waitUntilStable(ctx context.Context, admin *kadm.Client) (map[string]map[int32]int64, error) {
	last, since := int64(-1), time.Now()
	for {
		offsets, total, err := endOffsets(ctx, admin)
		if err != nil {
			return nil, err
		}
		if total != last {
			last, since = total, time.Now()
		} else if total > 0 && time.Since(since) > 4*maxSimulatedFlush {
			return offsets, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for sample data: %w", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func readAll(ctx context.Context, brokers []string, admin *kadm.Client, start map[string]map[int32]int64) ([]*kgo.Record, error) {
	end, _, err := endOffsets(ctx, admin)
	if err != nil {
		return nil, err
	}
	assign, want := map[string]map[int32]kgo.Offset{}, 0
	for topic, partitions := range end {
		for p, offset := range partitions {
			from := start[topic][p]
			if offset <= from {
				continue
			}
			if assign[topic] == nil {
				assign[topic] = map[int32]kgo.Offset{}
			}
			assign[topic][p] = kgo.NewOffset().At(from)
			want += int(offset - from)
		}
	}
	if want == 0 {
		return nil, nil
	}
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(assign))
	if err != nil {
		return nil, err
	}
	defer consumer.Close()
	var out []*kgo.Record
	for len(out) < want {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return nil, fmt.Errorf("read sample messages: %w", err)
		}
		out = append(out, fetches.Records()...)
	}
	slices.SortFunc(out, func(a, b *kgo.Record) int {
		if c := strings.Compare(a.Topic, b.Topic); c != 0 {
			return c
		}
		if a.Partition != b.Partition {
			return int(a.Partition - b.Partition)
		}
		return int(a.Offset - b.Offset)
	})
	return out, nil
}

func printableKey(key []byte) string {
	if utf8.Valid(key) && !strings.ContainsFunc(string(key), func(r rune) bool { return !unicode.IsPrint(r) }) {
		return string(key)
	}
	return "0x" + hex.EncodeToString(key)
}

func countItems(signal, encoding string, value []byte) int {
	if encoding == "raw" || strings.HasPrefix(encoding, "jaeger_") {
		return 1
	}
	json := encoding == "otlp_json"
	if !json && encoding != "otlp_proto" {
		return -1
	}
	switch signal {
	case "logs":
		var u plog.Unmarshaler = &plog.ProtoUnmarshaler{}
		if json {
			u = &plog.JSONUnmarshaler{}
		}
		if d, err := u.UnmarshalLogs(value); err == nil {
			return d.LogRecordCount()
		}
	case "metrics":
		var u pmetric.Unmarshaler = &pmetric.ProtoUnmarshaler{}
		if json {
			u = &pmetric.JSONUnmarshaler{}
		}
		if d, err := u.UnmarshalMetrics(value); err == nil {
			return d.DataPointCount()
		}
	case "traces":
		var u ptrace.Unmarshaler = &ptrace.ProtoUnmarshaler{}
		if json {
			u = &ptrace.JSONUnmarshaler{}
		}
		if d, err := u.UnmarshalTraces(value); err == nil {
			return d.SpanCount()
		}
	}
	return -1
}

// Sample data: two services, three items each. Items 1 and 2 of both services
// share trace A and B; the third log record has no trace.

var (
	sampleServices = []string{"checkout", "payments"}
	sampleTraceIDs = []pcommon.TraceID{{0xaa, 15: 1}, {0xbb, 15: 2}}
	sampleTime     = pcommon.NewTimestampFromTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	unsafeTopic    = regexp.MustCompile(`[^a-zA-Z0-9._-]`)
)

func fillResource(res pcommon.Resource, service string, cfg *kafkaexporter.Config) {
	res.Attributes().PutStr("service.name", service)
	if a := cfg.TopicFromAttribute; a != "" && a != "service.name" {
		res.Attributes().PutStr(a, "example-"+service)
	}
}

func sampleLogs(cfg *kafkaexporter.Config) plog.Logs {
	out := plog.NewLogs()
	for _, service := range sampleServices {
		rl := out.ResourceLogs().AppendEmpty()
		fillResource(rl.Resource(), service, cfg)
		records := rl.ScopeLogs().AppendEmpty().LogRecords()
		for i := range 3 {
			r := records.AppendEmpty()
			r.SetTimestamp(sampleTime)
			r.Body().SetStr(fmt.Sprintf("%s event %d", service, i+1))
			if i < len(sampleTraceIDs) {
				r.SetTraceID(sampleTraceIDs[i])
			}
		}
	}
	return out
}

func sampleTraces(cfg *kafkaexporter.Config) ptrace.Traces {
	out := ptrace.NewTraces()
	for s, service := range sampleServices {
		rs := out.ResourceSpans().AppendEmpty()
		fillResource(rs.Resource(), service, cfg)
		spans := rs.ScopeSpans().AppendEmpty().Spans()
		for i := range 3 {
			sp := spans.AppendEmpty()
			sp.SetTraceID(sampleTraceIDs[i%2])
			sp.SetSpanID(pcommon.SpanID{byte(s + 1), 7: byte(i + 1)})
			sp.SetName(fmt.Sprintf("%s operation %d", service, i+1))
			sp.SetStartTimestamp(sampleTime)
			sp.SetEndTimestamp(sampleTime + 1000)
		}
	}
	return out
}

func sampleMetrics(cfg *kafkaexporter.Config) pmetric.Metrics {
	out := pmetric.NewMetrics()
	for _, service := range sampleServices {
		rm := out.ResourceMetrics().AppendEmpty()
		fillResource(rm.Resource(), service, cfg)
		metrics := rm.ScopeMetrics().AppendEmpty().Metrics()
		for i := range 3 {
			m := metrics.AppendEmpty()
			m.SetName(fmt.Sprintf("example.metric.%d", i+1))
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetTimestamp(sampleTime)
			dp.SetIntValue(int64(i))
		}
	}
	return out
}

// withSampleMetadata fills in every metadata key the config reads.
func withSampleMetadata(ctx context.Context, cfg *kafkaexporter.Config) context.Context {
	keys := slices.Clone(cfg.IncludeMetadataKeys)
	for signal := range builtinEncodings {
		sc := signalConfig(cfg, signal)
		keys = append(keys, sc.TopicFromMetadataKey, sc.MessageKeyFromMetadataKey)
	}
	values := map[string][]string{}
	for _, k := range keys {
		if k != "" {
			values[k] = []string{"example-" + unsafeTopic.ReplaceAllString(k, "-")}
		}
	}
	return client.NewContext(ctx, client.Info{Metadata: client.NewMetadata(values)})
}
