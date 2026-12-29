// Package explain loads OpenTelemetry Collector configs and reports what the
// Kafka exporters in them will actually produce.
package explain

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/kafkaexporter"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/provider/envprovider"
	"go.opentelemetry.io/collector/confmap/provider/fileprovider"
)

// Pipeline is a collector pipeline that sends to a Kafka exporter.
type Pipeline struct {
	ID         string
	Signal     string
	Receivers  []string
	Processors []string
}

// Exporter is one Kafka exporter from the collector config.
type Exporter struct {
	ID        string
	Config    *kafkaexporter.Config
	ConfigErr error // set when the exporter itself would reject the config
	Pipelines []Pipeline
}

// Signals returns the distinct signals sent to the exporter.
func (e *Exporter) Signals() []string {
	var out []string
	for _, p := range e.Pipelines {
		if !slices.Contains(out, p.Signal) {
			out = append(out, p.Signal)
		}
	}
	slices.Sort(out)
	return out
}

// Collector holds the parts of a collector config this tool needs.
type Collector struct {
	Exporters         []*Exporter
	UnsetEnv          []string
	receivers         map[string]any
	processors        map[string]any
	enabledExtensions []string
}

// Load resolves a collector config file, including ${env:NAME} references.
func Load(ctx context.Context, path string) (*Collector, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(abs)
	if err != nil {
		return nil, err
	}
	resolver, err := confmap.NewResolver(confmap.ResolverSettings{
		URIs:              []string{"file:" + abs},
		DefaultScheme:     "env",
		ProviderFactories: []confmap.ProviderFactory{fileprovider.NewFactory(), envprovider.NewFactory()},
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = resolver.Shutdown(ctx) }()
	conf, err := resolver.Resolve(ctx)
	if err != nil {
		return nil, fmt.Errorf("resolve config: %w", err)
	}

	root := conf.ToStringMap()
	service := asMap(root["service"])
	c := &Collector{
		UnsetEnv:          unsetEnv(string(raw)),
		receivers:         asMap(root["receivers"]),
		processors:        asMap(root["processors"]),
		enabledExtensions: asStrings(service["extensions"]),
	}

	exporters := asMap(root["exporters"])
	for _, id := range sortedKeys(exporters) {
		if componentType(id) != "kafka" {
			continue
		}
		exp := &Exporter{ID: id}
		exp.Config, exp.ConfigErr = decodeExporter(asMap(exporters[id]))
		c.Exporters = append(c.Exporters, exp)
	}
	if len(c.Exporters) == 0 {
		return nil, errors.New("no kafka exporter found under exporters")
	}

	pipelines := asMap(service["pipelines"])
	for _, id := range sortedKeys(pipelines) {
		p := asMap(pipelines[id])
		for _, exp := range c.Exporters {
			if slices.Contains(asStrings(p["exporters"]), exp.ID) {
				exp.Pipelines = append(exp.Pipelines, Pipeline{
					ID:         id,
					Signal:     componentType(id),
					Receivers:  asStrings(p["receivers"]),
					Processors: asStrings(p["processors"]),
				})
			}
		}
	}
	return c, nil
}

// decodeExporter uses the exporter's own defaults, decoding and validation, so
// results match the collector release pinned in go.mod.
func decodeExporter(raw map[string]any) (*kafkaexporter.Config, error) {
	cfg := kafkaexporter.NewFactory().CreateDefaultConfig().(*kafkaexporter.Config)
	if err := confmap.NewFromStringMap(raw).Unmarshal(cfg); err != nil {
		return nil, err
	}
	return cfg, confmap.Validate(cfg)
}

var envRef = regexp.MustCompile(`\$?\$\{(?:env:)?([A-Za-z_][A-Za-z0-9_]*)\}`)

// unsetEnv lists environment variables the file references that are not set.
func unsetEnv(raw string) []string {
	var out []string
	for line := range strings.Lines(raw) {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		for _, m := range envRef.FindAllStringSubmatch(line, -1) {
			if strings.HasPrefix(m[0], "$$") {
				continue // escaped, not a reference
			}
			if _, ok := os.LookupEnv(m[1]); !ok && !slices.Contains(out, m[1]) {
				out = append(out, m[1])
			}
		}
	}
	return out
}

func componentType(id string) string {
	t, _, _ := strings.Cut(id, "/")
	return strings.TrimSpace(t)
}

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func asStrings(v any) []string {
	list, _ := v.([]any)
	out := make([]string, 0, len(list))
	for _, item := range list {
		out = append(out, fmt.Sprint(item))
	}
	return out
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
