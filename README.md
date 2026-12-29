# kafkaexplain

See what the Kafka exporter in your OpenTelemetry Collector config will actually write to Kafka, before you deploy it.

How telemetry is split into Kafka messages, which key each message gets and which topic it goes to depend on several settings that interact. `kafkaexplain` runs the real [Kafka exporter](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/kafkaexporter) against an in-process fake Kafka and prints the messages it produced. It also flags settings that load fine but probably don't do what you want.

It never connects to your brokers. Auth, TLS and persistent storage settings are removed before the exporter runs, and `record_headers` values are shown as `[REDACTED]`.

## Install

Needs Go 1.26 or newer.

```bash
go install github.com/AkashRupapara/kafkaexplain@latest
```

## Use

```bash
kafkaexplain collector-config.yaml
```

For [this config](examples/one-log-per-message.yaml), which sets `max_size: 1`:

```text
kafka
  info     sending_queue::batch::max_size is 1 item, so each log record, span or data point becomes its own Kafka message [one-item-per-message]

  logs: a sample request with 6 items from 2 services becomes 6 Kafka message(s)
    TOPIC     PARTITION  KEY  ITEMS  HEADERS
    app-logs  5          -    1      -
    app-logs  5          -    1      -
    ...
```

Partition numbers come from a fake topic with 6 partitions, and unkeyed messages can land on a different partition each run.

| Flag | Effect |
|---|---|
| `--json` | Print JSON |
| `--strict` | Exit 1 on warnings as well as errors |
| `--no-simulate` | Only check the config |

Exit codes: `0` fine, `1` problems found, `2` the tool could not finish.

## Checks

| Rule | Severity | Meaning |
|---|---|---|
| `invalid-config` | error | The exporter itself rejects the config |
| `unknown-encoding` | error | The encoding is not built in and no enabled extension has that ID |
| `metadata-never-set` | warning | A topic, key or header is read from request metadata that nothing in the pipeline sets, or that the `batch` processor drops |
| `partitioner-ignores-key` | warning | Records are keyed, but `round_robin` or `least_backup` ignores keys |
| `batch-exceeds-message-limit` | warning | A full batch can be larger than `producer::max_message_bytes` |
| `raw-drops-attributes` | warning | `raw` encoding keeps only the log body |
| `option-has-no-effect` | warning | A `partition_*` option is set for a signal this exporter never receives |
| `unused-exporter` | warning | No pipeline uses the exporter |
| `one-item-per-message` | info | Every item becomes its own message |

## Limits

- Results match the exporter release pinned in `go.mod`, currently **v0.167.0**. Other collector versions may behave differently.
- Samples start at the exporter. Receivers and processors are not run, and `example-*` values stand in for request metadata.
- Profiles, encoding extensions and partitioner extensions are checked but not simulated.
- Pipelines fed by connectors or less common processors are never flagged by `metadata-never-set`, because the tool can't tell what they set.
- Only a single config file is read. `${env:NAME}` works; other config providers don't.

## Develop

```bash
go test ./...
```

Simulation tests run the real exporter, so they also show behaviour changes when the dependency is upgraded.

This is an independent project, not affiliated with OpenTelemetry. MIT licensed.
