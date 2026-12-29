// Command kafkaexplain shows what the Kafka exporters in an OpenTelemetry
// Collector config will actually write to Kafka.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/AkashRupapara/kafkaexplain/internal/explain"
)

type signalReport struct {
	Signal     string              `json:"signal"`
	Simulation *explain.Simulation `json:"simulation,omitempty"`
	Note       string              `json:"note,omitempty"`
}

type exporterReport struct {
	Exporter string            `json:"exporter"`
	Findings []explain.Finding `json:"findings"`
	Signals  []signalReport    `json:"signals,omitempty"`
}

type report struct {
	UnsetEnv  []string         `json:"unset_env,omitempty"`
	Exporters []exporterReport `json:"exporters"`
}

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

// run returns 0 when the config is fine, 1 when there are problems, 2 when the
// tool could not do its job.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kafkaexplain", flag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "print JSON")
	strict := fs.Bool("strict", false, "exit 1 on warnings too")
	noSim := fs.Bool("no-simulate", false, "only check the config, don't run the exporter")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: kafkaexplain [flags] collector-config.yaml")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 1 {
		fs.Usage()
		return 2
	}

	collector, err := explain.Load(ctx, fs.Arg(0))
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 2
	}

	rep, code := report{UnsetEnv: collector.UnsetEnv}, 0
	for _, exp := range collector.Exporters {
		er := exporterReport{Exporter: exp.ID, Findings: collector.Check(exp)}
		failed := false
		for _, f := range er.Findings {
			failed = failed || f.Severity == explain.Error
			if f.Severity == explain.Error || (*strict && f.Severity == explain.Warning) {
				code = max(code, 1)
			}
		}
		if !failed && !*noSim {
			for _, signal := range exp.Signals() {
				sr := signalReport{Signal: signal}
				sr.Simulation, err = explain.Simulate(ctx, exp.Config, signal)
				if err != nil {
					sr.Note = err.Error()
					if !errors.Is(err, explain.ErrNotSimulated) {
						sr.Note = "simulation failed: " + sr.Note
						code = 2
					}
				}
				er.Signals = append(er.Signals, sr)
			}
		}
		rep.Exporters = append(rep.Exporters, er)
	}

	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		err = enc.Encode(rep)
	} else {
		err = printText(stdout, rep)
	}
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 2
	}
	return code
}

func printText(out io.Writer, rep report) error {
	var b strings.Builder
	simulated := false
	if len(rep.UnsetEnv) > 0 {
		fmt.Fprintf(&b, "note: these environment variables are not set and were read as empty: %s\n\n", strings.Join(rep.UnsetEnv, ", "))
	}
	for i, er := range rep.Exporters {
		if i > 0 {
			b.WriteString("\n")
		}
		fmt.Fprintf(&b, "%s\n", er.Exporter)
		if len(er.Findings) == 0 {
			b.WriteString("  no problems found\n")
		}
		for _, f := range er.Findings {
			fmt.Fprintf(&b, "  %-7s  %s [%s]\n", f.Severity, f.Message, f.Rule)
			if f.Fix != "" {
				fmt.Fprintf(&b, "           fix: %s\n", f.Fix)
			}
		}
		for _, sr := range er.Signals {
			if sr.Simulation == nil {
				fmt.Fprintf(&b, "\n  %s: %s\n", sr.Signal, sr.Note)
				continue
			}
			simulated = true
			n := len(sr.Simulation.Messages)
			fmt.Fprintf(&b, "\n  %s: a sample request with %d items from 2 services becomes %d Kafka message(s)\n", sr.Signal, sr.Simulation.SampleItems, n)
			tw := tabwriter.NewWriter(&b, 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "    TOPIC\tPARTITION\tKEY\tITEMS\tHEADERS")
			for _, m := range sr.Simulation.Messages {
				items := fmt.Sprint(m.Items)
				if m.Items < 0 {
					items = "?"
				}
				var headers []string
				for _, k := range slices.Sorted(maps.Keys(m.Headers)) {
					headers = append(headers, k+"="+m.Headers[k])
				}
				fmt.Fprintf(tw, "    %s\t%d\t%s\t%s\t%s\n", m.Topic, m.Partition, orDash(m.Key), items, orDash(strings.Join(headers, " ")))
			}
			if err := tw.Flush(); err != nil {
				return err
			}
		}
	}
	if simulated {
		b.WriteString("\nSamples start at the exporter: receivers and processors are not run, and example-* values stand in for request metadata.\n")
	}
	_, err := io.WriteString(out, b.String())
	return err
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
