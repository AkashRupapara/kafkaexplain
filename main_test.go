package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		args []string
		code int
		want string // expected in stdout or stderr
	}{
		{"one log per message", []string{"examples/one-log-per-message.yaml"}, 0, "becomes 6 Kafka message(s)"},
		{"key by attribute", []string{"--strict", "examples/key-by-span-attribute.yaml"}, 0, "no problems found"},
		{"warnings pass", []string{"--no-simulate", "examples/mistakes.yaml"}, 0, "metadata-never-set"},
		{"warnings fail when strict", []string{"--strict", "--no-simulate", "examples/mistakes.yaml"}, 1, "partitioner-ignores-key"},
		{"missing file", []string{"nope.yaml"}, 2, "no such file"},
		{"no argument", nil, 2, "usage:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			if code := run(context.Background(), tc.args, &out, &out); code != tc.code {
				t.Errorf("exit code %d, want %d", code, tc.code)
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Errorf("output is missing %q:\n%s", tc.want, out.String())
			}
		})
	}
}

func TestRunJSON(t *testing.T) {
	t.Parallel()
	var out, stderr bytes.Buffer
	if code := run(context.Background(), []string{"--json", "examples/one-log-per-message.yaml"}, &out, &stderr); code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr.String())
	}
	var rep report
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if n := len(rep.Exporters[0].Signals[0].Simulation.Messages); n != 6 {
		t.Errorf("got %d messages, want 6", n)
	}
}
