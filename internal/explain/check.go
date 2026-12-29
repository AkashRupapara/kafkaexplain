package explain

import (
	"fmt"
	"slices"
	"strings"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/kafkaexporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

// Severity ranks a finding.
type Severity string

// Severities, from most to least serious.
const (
	Error   Severity = "error"
	Warning Severity = "warning"
	Info    Severity = "info"
)

// Finding is one problem or note about an exporter.
type Finding struct {
	Rule     string   `json:"rule"`
	Severity Severity `json:"severity"`
	Message  string   `json:"message"`
	Fix      string   `json:"fix,omitempty"`
}

var builtinEncodings = map[string][]string{
	"logs":     {"otlp_proto", "otlp_json", "raw"},
	"metrics":  {"otlp_proto", "otlp_json"},
	"traces":   {"otlp_proto", "otlp_json", "jaeger_proto", "jaeger_json", "zipkin_proto", "zipkin_json"},
	"profiles": {"otlp_proto", "otlp_json"},
}

func signalConfig(cfg *kafkaexporter.Config, signal string) kafkaexporter.SignalConfig {
	switch signal {
	case "logs":
		return cfg.Logs
	case "metrics":
		return cfg.Metrics
	case "traces":
		return cfg.Traces
	default:
		return cfg.Profiles
	}
}

func batchConfig(cfg *kafkaexporter.Config) *exporterhelper.BatchConfig {
	if !cfg.QueueBatchConfig.HasValue() || !cfg.QueueBatchConfig.Get().Batch.HasValue() {
		return nil
	}
	return cfg.QueueBatchConfig.Get().Batch.Get()
}

// Check returns findings for one exporter.
func (c *Collector) Check(exp *Exporter) []Finding {
	if exp.ConfigErr != nil {
		f := Finding{Rule: "invalid-config", Severity: Error, Message: uniqueLines(exp.ConfigErr.Error())}
		if strings.Contains(f.Message, "`max_size`") && strings.Contains(f.Message, "`min_size`") {
			f.Fix = "min_size has a large default, so set sending_queue::batch::min_size explicitly when you lower max_size"
		}
		if strings.Contains(f.Message, "no partitioner type configured") {
			f.Fix = "an option with no value is ignored; write round_robin: {} or least_backup: {}"
		}
		if strings.Contains(f.Message, "'record_headers' source data must be an array") {
			f.Fix = "write each header as a list item with name and value, such as - {name: env, value: prod}"
		}
		return []Finding{f}
	}

	var out []Finding
	add := func(rule string, sev Severity, fix, format string, args ...any) {
		f := Finding{Rule: rule, Severity: sev, Message: fmt.Sprintf(format, args...), Fix: fix}
		if !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	cfg := exp.Config
	signals := exp.Signals()

	if len(signals) == 0 {
		add("unused-exporter", Warning, "add it to a pipeline under service::pipelines", "no pipeline uses this exporter")
	}

	for _, signal := range signals {
		sc := signalConfig(cfg, signal)
		if !slices.Contains(builtinEncodings[signal], sc.Encoding) && !slices.Contains(c.enabledExtensions, sc.Encoding) {
			add("unknown-encoding", Error,
				fmt.Sprintf("use one of %s, or list the encoding extension under service::extensions", strings.Join(builtinEncodings[signal], ", ")),
				"%s::encoding %q is not built in for %s and no enabled extension has that ID, so the collector will fail to start", signal, sc.Encoding, signal)
		}
		if signal == "logs" && sc.Encoding == "raw" {
			add("raw-drops-attributes", Warning, "use otlp_json or otlp_proto to keep them",
				"logs::encoding raw writes only the log body; resource and log attributes are dropped")
		}
		if key, ok := recordKey(cfg, signal); ok && (cfg.RecordPartitioner.RoundRobin != nil || cfg.RecordPartitioner.LeastBackup != nil) {
			add("partitioner-ignores-key", Warning, "use record_partitioner::sticky_key if records with the same key must share a partition",
				"%s records are keyed by %s, but this record_partitioner ignores keys, so records with the same key can land on different partitions", signal, key)
		}
	}

	if len(signals) > 0 {
		for _, opt := range []struct {
			on           bool
			name, signal string
		}{
			{cfg.PartitionTracesByID, "partition_traces_by_id", "traces"},
			{cfg.PartitionMetricsByResourceAttributes, "partition_metrics_by_resource_attributes", "metrics"},
			{cfg.PartitionLogsByResourceAttributes, "partition_logs_by_resource_attributes", "logs"},
			{cfg.PartitionLogsByTraceID, "partition_logs_by_trace_id", "logs"},
		} {
			if opt.on && !slices.Contains(signals, opt.signal) {
				add("option-has-no-effect", Warning, "", "%s has no effect because no %s pipeline uses this exporter", opt.name, opt.signal)
			}
		}
	}

	if b := batchConfig(cfg); b != nil {
		if b.Sizer == exporterhelper.RequestSizerTypeItems && b.MaxSize == 1 {
			add("one-item-per-message", Info, "", "sending_queue::batch::max_size is 1 item, so each log record, span or data point becomes its own Kafka message")
		}
		if b.Sizer == exporterhelper.RequestSizerTypeBytes && b.MaxSize > int64(cfg.Producer.MaxMessageBytes) {
			add("batch-exceeds-message-limit", Warning, "set sending_queue::batch::max_size below producer::max_message_bytes, with some headroom",
				"sending_queue::batch::max_size (%d bytes) is above producer::max_message_bytes (%d), so a full batch can be rejected as too large", b.MaxSize, cfg.Producer.MaxMessageBytes)
		}
	}

	for _, p := range exp.Pipelines {
		sc := signalConfig(cfg, p.Signal)
		check := func(option, key, effect string) {
			if key == "" {
				return
			}
			if missing, why := c.metadataMissing(p, key); missing {
				add("metadata-never-set", Warning,
					fmt.Sprintf("set %q with the partitioning processor, or enable include_metadata on the receiver and send it as a request header", key),
					"%s: %s reads request metadata %q, but %s, so %s", p.ID, option, key, why, effect)
			}
		}
		check(p.Signal+"::topic_from_metadata_key", sc.TopicFromMetadataKey, "the fallback topic is used")
		check(p.Signal+"::message_key_from_metadata_key", sc.MessageKeyFromMetadataKey, "records get no key from it")
		for _, k := range cfg.IncludeMetadataKeys {
			check("include_metadata_keys", k, "the header is never written")
		}
	}
	return out
}

// uniqueLines drops repeats, since the same error can be reported by the
// exporter and again by one of its nested settings.
func uniqueLines(s string) string {
	var out []string
	for line := range strings.SplitSeq(s, "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !slices.Contains(out, line) {
			out = append(out, line)
		}
	}
	return strings.ReplaceAll(strings.Join(out, "; "), ":; ", ": ")
}

// recordKey describes what a signal's records are keyed by.
func recordKey(cfg *kafkaexporter.Config, signal string) (string, bool) {
	sc := signalConfig(cfg, signal)
	switch {
	case sc.MessageKeyFromMetadataKey != "":
		return fmt.Sprintf("metadata %q", sc.MessageKeyFromMetadataKey), true
	case signal == "traces" && (cfg.PartitionTracesByID || strings.HasPrefix(sc.Encoding, "jaeger_")):
		return "trace ID", true
	case signal == "logs" && cfg.PartitionLogsByTraceID:
		return "trace ID", true
	case signal == "logs" && cfg.PartitionLogsByResourceAttributes,
		signal == "metrics" && cfg.PartitionMetricsByResourceAttributes:
		return "a hash of the resource attributes", true
	}
	return "", false
}

// passThrough lists processors known to leave request metadata alone.
var passThrough = []string{
	"memory_limiter", "resource", "attributes", "filter", "transform", "redaction",
	"resourcedetection", "resource_detection", "k8sattributes", "k8s_attributes", "probabilistic_sampler",
}

// metadataMissing reports whether key can never reach the exporter. It only
// says yes when every component in the pipeline is one it understands.
func (c *Collector) metadataMissing(p Pipeline, key string) (bool, string) {
	missing, why := true, "no OTLP receiver in this pipeline has include_metadata enabled"
	for _, id := range p.Receivers {
		if componentType(id) != "otlp" || otlpIncludesMetadata(asMap(c.receivers[id])) {
			missing = false
		}
	}
	for _, id := range p.Processors {
		cfg := asMap(c.processors[id])
		switch t := componentType(id); {
		case t == "partitioning":
			for k := range asMap(cfg["keys"]) {
				if strings.EqualFold(k, key) {
					missing = false
				}
			}
		case t == "batch":
			if !slices.ContainsFunc(asStrings(cfg["metadata_keys"]), func(k string) bool { return strings.EqualFold(k, key) }) {
				missing, why = true, fmt.Sprintf("the %s processor drops it (not in its metadata_keys)", id)
			}
		case !slices.Contains(passThrough, t):
			missing = false // it may set metadata, so don't guess
		}
	}
	return missing, why
}

func otlpIncludesMetadata(receiver map[string]any) bool {
	for _, proto := range asMap(receiver["protocols"]) {
		if on, _ := asMap(proto)["include_metadata"].(bool); on {
			return true
		}
	}
	return false
}
