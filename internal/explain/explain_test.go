package explain

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

// load builds a collector config around one kafka exporter. Exporter lines are
// indented by the caller relative to the exporter's own settings.
func load(t *testing.T, signal, processors, pipelineProcessors, exporter string) *Collector {
	t.Helper()
	indent := func(s string, n int) string {
		var b strings.Builder
		for line := range strings.Lines(strings.Trim(s, "\n")) {
			b.WriteString(strings.Repeat(" ", n) + line)
		}
		return b.String()
	}
	yaml := "receivers:\n  otlp:\n    protocols:\n      grpc:\n" +
		"processors:\n" + indent(processors, 2) + "\n" +
		"exporters:\n  kafka:\n" + indent(exporter, 4) + "\n" +
		"service:\n  pipelines:\n    " + signal + ":\n      receivers: [otlp]\n      processors: [" + pipelineProcessors + "]\n      exporters: [kafka]\n"
	return loadYAML(t, yaml)
}

func loadYAML(t *testing.T, yaml string) *Collector {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(context.Background(), path)
	if err != nil {
		t.Fatalf("Load: %v\n%s", err, yaml)
	}
	return c
}

func valid(t *testing.T, c *Collector) *Exporter {
	t.Helper()
	if err := c.Exporters[0].ConfigErr; err != nil {
		t.Fatalf("test config is invalid: %v", err)
	}
	return c.Exporters[0]
}

func rules(findings []Finding) []string {
	out := []string{}
	for _, f := range findings {
		out = append(out, f.Rule)
	}
	return out
}

func TestCheck(t *testing.T) {
	t.Parallel()
	batchDrops := "batch:\n"
	batchKeeps := "batch:\n  metadata_keys: [Tenant]\n"
	partitioning := "partitioning:\n  keys:\n    tenant: 'resource.attributes[\"tenant\"]'\n"
	keyed := "traces:\n  message_key_from_metadata_key: tenant\n"

	for _, tc := range []struct {
		name, signal, processors, use, exporter string
		want                                    []string
	}{
		{name: "defaults", signal: "logs", want: []string{}},
		{name: "both log partition options", signal: "logs", exporter: "partition_logs_by_trace_id: true\npartition_logs_by_resource_attributes: true", want: []string{"invalid-config"}},
		{name: "unknown field", signal: "logs", exporter: "topicc: x", want: []string{"invalid-config"}},
		{name: "headers as a map", signal: "logs", exporter: "record_headers:\n  env: prod", want: []string{"invalid-config"}},
		{name: "max_size without min_size", signal: "logs", exporter: "sending_queue:\n  batch:\n    sizer: items\n    max_size: 1", want: []string{"invalid-config"}},
		{name: "one item", signal: "logs", exporter: "sending_queue:\n  batch:\n    sizer: items\n    min_size: 1\n    max_size: 1", want: []string{"one-item-per-message"}},
		{name: "raw logs", signal: "logs", exporter: "logs:\n  encoding: raw", want: []string{"raw-drops-attributes"}},
		{name: "raw on traces", signal: "traces", exporter: "traces:\n  encoding: raw", want: []string{"unknown-encoding"}},
		{name: "option for another signal", signal: "logs", exporter: "partition_traces_by_id: true", want: []string{"option-has-no-effect"}},
		{name: "round robin ignores key", signal: "traces", exporter: "partition_traces_by_id: true\nrecord_partitioner:\n  round_robin: {}", want: []string{"partitioner-ignores-key"}},
		{name: "round robin without key", signal: "traces", exporter: "record_partitioner:\n  round_robin: {}", want: []string{}},
		{name: "batch above message limit", signal: "logs", exporter: "sending_queue:\n  batch:\n    sizer: bytes\n    min_size: 1\n    max_size: 2000000", want: []string{"batch-exceeds-message-limit"}},
		{name: "metadata never set", signal: "traces", exporter: keyed, want: []string{"metadata-never-set"}},
		{name: "metadata set by partitioning", signal: "traces", processors: partitioning, use: "partitioning", exporter: keyed, want: []string{}},
		{name: "metadata dropped by batch", signal: "traces", processors: partitioning + batchDrops, use: "partitioning, batch", exporter: keyed, want: []string{"metadata-never-set"}},
		{name: "metadata kept by batch", signal: "traces", processors: partitioning + batchKeeps, use: "partitioning, batch", exporter: keyed, want: []string{}},
		{name: "unfamiliar processor may set it", signal: "traces", processors: "custom:\n", use: "custom", exporter: keyed, want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := load(t, tc.signal, tc.processors, tc.use, tc.exporter)
			findings := c.Check(c.Exporters[0])
			if got := rules(findings); !slices.Equal(got, tc.want) {
				t.Errorf("got %v, want %v\n%+v", got, tc.want, findings)
			}
		})
	}
}

func TestLoad(t *testing.T) {
	t.Setenv("KE_SET", "from-env")
	c := loadYAML(t, `
# ${env:KE_IN_COMMENT}
exporters:
  kafka/a:
    logs:
      topic: ${env:KE_SET}
    client_id: ${env:KE_UNSET}
    rack_id: $${KE_ESCAPED}
  kafka/b:
  debug:
service:
  extensions: [text_encoding]
  pipelines:
    logs/one: {receivers: [x], exporters: [kafka/a, debug]}
    logs/two: {receivers: [x], exporters: [kafka/a]}
`)
	if !slices.Equal(c.UnsetEnv, []string{"KE_UNSET"}) {
		t.Errorf("UnsetEnv = %v", c.UnsetEnv)
	}
	if len(c.Exporters) != 2 {
		t.Fatalf("got %d exporters", len(c.Exporters))
	}
	a, b := c.Exporters[0], c.Exporters[1]
	if a.ConfigErr != nil || a.Config.Logs.Topic != "from-env" || len(a.Pipelines) != 2 || !slices.Equal(a.Signals(), []string{"logs"}) {
		t.Errorf("unexpected kafka/a: %+v", a)
	}
	if got := rules(c.Check(b)); !slices.Equal(got, []string{"unused-exporter"}) {
		t.Errorf("kafka/b findings = %v", got)
	}
}

// These run the real exporter, so they also catch behaviour changes when the
// exporter dependency is upgraded.
func TestSimulate(t *testing.T) {
	t.Parallel()
	const traceA, traceB = "aa000000000000000000000000000001", "bb000000000000000000000000000002"

	summary := func(ms []Message) (items []int, keys, topics []string) {
		for _, m := range ms {
			items = append(items, m.Items)
			keys = append(keys, m.Key)
			topics = append(topics, m.Topic)
		}
		slices.Sort(items)
		slices.Sort(keys)
		slices.Sort(topics)
		return items, slices.Compact(keys), slices.Compact(topics)
	}

	for _, tc := range []struct {
		name, signal, exporter string
		items                  []int
		keys, topics           []string
		keyCount               int // used instead of keys when they are hashes
	}{
		{name: "defaults", signal: "logs", items: []int{6}, keys: []string{""}, topics: []string{"otlp_logs"}},
		{name: "no queue", signal: "logs", exporter: "sending_queue:\n  enabled: false", items: []int{6}, topics: []string{"otlp_logs"}},
		{name: "one log per message", signal: "logs", exporter: "logs:\n  encoding: otlp_json\nsending_queue:\n  batch:\n    sizer: items\n    min_size: 1\n    max_size: 1", items: []int{1, 1, 1, 1, 1, 1}, topics: []string{"otlp_logs"}},
		{name: "raw", signal: "logs", exporter: "logs:\n  encoding: raw", items: []int{1, 1, 1, 1, 1, 1}, topics: []string{"otlp_logs"}},
		{name: "logs by resource", signal: "logs", exporter: "partition_logs_by_resource_attributes: true", items: []int{3, 3}, keyCount: 2, topics: []string{"otlp_logs"}},
		{name: "logs by trace", signal: "logs", exporter: "partition_logs_by_trace_id: true", items: []int{1, 1, 1, 1, 1, 1}, keys: []string{"", traceA, traceB}, topics: []string{"otlp_logs"}},
		{name: "traces by id", signal: "traces", exporter: "partition_traces_by_id: true", items: []int{1, 1, 2, 2}, keys: []string{traceA, traceB}, topics: []string{"otlp_spans"}},
		{name: "partition-aware", signal: "traces", exporter: "partition_traces_by_id: true\npartition_aware_batching:\n  enabled: true", items: []int{2, 4}, keys: []string{traceA, traceB}, topics: []string{"otlp_spans"}},
		{name: "jaeger", signal: "traces", exporter: "traces:\n  encoding: jaeger_proto", items: []int{1, 1, 1, 1, 1, 1}, keyCount: 2, topics: []string{"otlp_spans"}},
		{name: "topic from attribute", signal: "metrics", exporter: "topic_from_attribute: service.name", items: []int{3, 3}, topics: []string{"checkout", "payments"}},
		{name: "topic and key from metadata", signal: "traces", exporter: "traces:\n  topic_from_metadata_key: t\n  message_key_from_metadata_key: k", items: []int{6}, keys: []string{"example-k"}, topics: []string{"example-t"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := load(t, tc.signal, "", "", tc.exporter)
			sim, err := Simulate(context.Background(), valid(t, c).Config, tc.signal)
			if err != nil {
				t.Fatal(err)
			}
			items, keys, topics := summary(sim.Messages)
			if !slices.Equal(items, tc.items) {
				t.Errorf("items per message = %v, want %v", items, tc.items)
			}
			if !slices.Equal(topics, tc.topics) {
				t.Errorf("topics = %v, want %v", topics, tc.topics)
			}
			if tc.keyCount > 0 && len(keys) != tc.keyCount {
				t.Errorf("keys = %q, want %d distinct", keys, tc.keyCount)
			}
			if tc.keys != nil && !slices.Equal(keys, tc.keys) {
				t.Errorf("keys = %q, want %q", keys, tc.keys)
			}
		})
	}
}

// Backs the partitioner-ignores-key warning with real exporter behaviour.
func TestSimulateRoundRobinSplitsKeys(t *testing.T) {
	t.Parallel()
	spread := func(partitioner string) int {
		c := load(t, "traces", "", "", "traces:\n  encoding: jaeger_proto\nrecord_partitioner:\n  "+partitioner)
		sim, err := Simulate(context.Background(), valid(t, c).Config, "traces")
		if err != nil {
			t.Fatal(err)
		}
		partitions := map[int32]bool{}
		for _, m := range sim.Messages {
			if m.Key == sim.Messages[0].Key {
				partitions[m.Partition] = true
			}
		}
		return len(partitions)
	}
	if n := spread("sticky_key: {hasher: murmur2}"); n != 1 {
		t.Errorf("sticky_key put one key on %d partitions", n)
	}
	if n := spread("round_robin: {}"); n < 2 {
		t.Errorf("round_robin put one key on %d partition", n)
	}
}

func TestSimulateHeaders(t *testing.T) {
	t.Parallel()
	c := load(t, "logs", "", "", "signal_header: true\ninclude_metadata_keys: [tenant]\nrecord_headers:\n  - {name: token, value: s3cret-1}\n  - {name: token, value: s3cret-2}")
	cfg := valid(t, c).Config
	sim, err := Simulate(context.Background(), cfg, "logs")
	if err != nil {
		t.Fatal(err)
	}
	got := slices.Clone(sim.Messages[0].Headers)
	slices.SortFunc(got, func(a, b Header) int { return strings.Compare(a.Name, b.Name) })
	want := []Header{{"otelcol.signal", "logs"}, {"tenant", "example-tenant"}, {"token", redacted}, {"token", redacted}}
	if !slices.Equal(got, want) {
		t.Errorf("headers = %v, want %v", got, want)
	}
	if string(cfg.RecordHeaders[0].Value) != "s3cret-1" {
		t.Error("Simulate changed the caller's headers")
	}
}

func TestSimulateNeverContactsConfiguredBroker(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var connections atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Add(1)
			_ = conn.Close()
		}
	}()
	c := load(t, "logs", "", "", "brokers: [\""+listener.Addr().String()+"\"]\nauth:\n  sasl:\n    username: u\n    password: p\n    mechanism: PLAIN\ntls:\n  ca_file: /does/not/exist\nsending_queue:\n  storage: file_storage")
	cfg := valid(t, c).Config
	if _, err := Simulate(context.Background(), cfg, "logs"); err != nil {
		t.Fatal(err)
	}
	_ = listener.Close()
	<-done
	if n := connections.Load(); n != 0 {
		t.Errorf("configured broker got %d connections", n)
	}
	if cfg.ClientConfig.Brokers[0] != listener.Addr().String() || cfg.ClientConfig.TLS == nil {
		t.Error("Simulate changed the caller's config")
	}
}

func TestSimulateUnsupported(t *testing.T) {
	t.Parallel()
	for name, exporter := range map[string]string{
		"encoding extension":    "logs:\n  encoding: text_encoding",
		"partitioner extension": "record_partitioner:\n  extension: custom",
	} {
		c := load(t, "logs", "", "", exporter)
		if _, err := Simulate(context.Background(), valid(t, c).Config, "logs"); !errors.Is(err, ErrNotSimulated) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}
