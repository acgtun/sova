# Sova

[![Build Status](https://github.com/strimzi/sova/actions/workflows/build.yml/badge.svg)](https://github.com/strimzi/sova/actions/workflows/build.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](http://www.apache.org/licenses/LICENSE-2.0)
[![Twitter Follow](https://img.shields.io/twitter/follow/strimziio?style=social)](https://twitter.com/strimziio)
[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fstrimzi%2Fsova.svg?type=shield)](https://app.fossa.com/projects/git%2Bgithub.com%2Fstrimzi%2Fsova?ref=badge_shield)

Sova is a Kafka consumer group metrics exporter for Prometheus, written in pure Java.

---

## Running

This repository builds a ZIP distribution, not a container image. 
Images are built in the `strimzi-kafka-operator` repository. 
Unpack the ZIP and run the `Main` class on the classpath, with configuration supplied as environment variables:

```bash
unzip sova-*.zip && cd sova-*/
export STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION='bootstrap.servers=kafka-bootstrap:9093
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/path/to/ca.crt'
java -classpath "libs/*" io.strimzi.sova.Main
```

Metrics are available at `http://localhost:9404/metrics`.
The liveness probe is at `http://localhost:8080/healthy` and the readiness probe at `http://localhost:8080/ready`.

### Authentication

Sova connects to Kafka in plaintext unless told otherwise.
The bootstrap servers, TLS, mutual TLS, SASL and any other Kafka client setting are configured through `STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION`.
Its value is Kafka client properties, one `key=value` per line.
`bootstrap.servers` is required; Sova fails at startup without it.
Every entry is passed to the Kafka `Admin` client as it is, for example:

```properties
bootstrap.servers=my-cluster-kafka-bootstrap:9093
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/path/to/ca.crt
```

A value that is not valid properties syntax fails Sova at startup.

Because the properties are passed to the Kafka client unchanged, Kafka config providers (`config.providers=...`) work as usual.
Use them to read credentials from files, environment variables, or Kubernetes Secrets, for example with the [Strimzi Kubernetes config provider](https://github.com/strimzi/kafka-kubernetes-config-provider).
The Strimzi Kubernetes config provider is included in the Sova distribution.
Any other provider's JAR must be added to the classpath.

> **Note:** 
> At startup, Sova logs only the keys of this variable, never the values to keep credentials out of the log.

The `/metrics` endpoint is served over plain HTTP.

---

## Metrics

| Metric name                                         | Labels                                       | Description                                                                                                                                                                             |
|-----------------------------------------------------|----------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `kafka_brokers`                                     | —                                            | Total number of brokers in the cluster                                                                                                                                                  |
| `kafka_broker_info`                                 | `id`, `address`                              | Broker metadata (always 1)                                                                                                                                                              |
| `kafka_topic_partitions`                            | `topic`                                      | Number of partitions for the topic                                                                                                                                                      |
| `kafka_topic_partition_current_offset`              | `topic`, `partition`                         | Latest (high-water-mark) offset                                                                                                                                                         |
| `kafka_topic_partition_oldest_offset`               | `topic`, `partition`                         | Earliest available offset                                                                                                                                                               |
| `kafka_topic_partition_leader`                      | `topic`, `partition`                         | Leader broker ID                                                                                                                                                                        |
| `kafka_topic_partition_replicas`                    | `topic`, `partition`                         | Total replica count                                                                                                                                                                     |
| `kafka_topic_partition_in_sync_replica`             | `topic`, `partition`                         | In-sync replica count                                                                                                                                                                   |
| `kafka_topic_partition_leader_is_preferred`         | `topic`, `partition`                         | 1 if preferred leader is elected                                                                                                                                                        |
| `kafka_topic_partition_under_replicated_partition`  | `topic`, `partition`                         | 1 if under-replicated                                                                                                                                                                   |
| `kafka_consumergroup_members`                       | `consumergroup`                              | Active member count                                                                                                                                                                     |
| `kafka_consumergroup_current_offset`                | `consumergroup`, `topic`, `partition`        | Committed offset                                                                                                                                                                        |
| `kafka_consumergroup_current_offset_sum`            | `consumergroup`, `topic`                     | Sum of committed offsets                                                                                                                                                                |
| `kafka_consumergroup_lag`                           | `consumergroup`, `topic`, `partition`        | Lag per partition                                                                                                                                                                       |
| `kafka_consumergroup_lag_sum`                       | `consumergroup`, `topic`                     | Sum of lags across partitions                                                                                                                                                           |
| `kafka_consumergroup_state`                         | `consumergroup`, `state`                     | Presence indicator: emits `1` for the group's current state (the `state` label), including `Empty` and `Dead`. Query a specific state, e.g. `kafka_consumergroup_state{state="Stable"}` |
| `sova_build_info`                                   | `version`, `revision`, `branch`, `java_info` | Build information                                                                                                                                                                       |
| `sova_last_successful_collection_timestamp_seconds` | —                                            | Unix timestamp of the last successful collection cycle, 0 if none has completed                                                                                                         |
| `sova_collection_failures_total` | — | Collection cycles that ended without publishing a snapshot |
| `sova_collection_duration_seconds` | — | Duration of the last finished collection cycle, successful or failed |
| `sova_shard_index` | — | Index of the shard this instance reports, `0` when not sharded; see [Sharding](#sharding) |
| `sova_shards` | — | Number of shards the cluster's topics and consumer groups are split between, `1` when not sharded |

The `process_*` and `jvm_*` families are exported too.

### Notes for dashboard authors

- **`-1` means "no commit", and it is a real sample.** If a consumer group has committed to a topic but not to every one of its partitions, the uncommitted partitions report `-1` in both `kafka_consumergroup_current_offset` and `kafka_consumergroup_lag`. Any `avg()`, `min()`, or `topk()` over raw `kafka_consumergroup_lag` must filter `> -1` first, or the uncommitted partitions will skew the result. `lag > N` threshold alerts are unaffected, since `-1` never trips a positive threshold.
- **Lag is never clamped and can be negative.** A committed offset ahead of the high-water mark is a real anomaly worth seeing, not a glitch, so it is reported as-is. Because the broker, topic, and consumer-group data is collected concurrently within a cycle, a busy partition can also show a small transient negative lag that means nothing — do not alert on `lag < 0` without a `for:` duration.
- **The `_sum` metrics are not the sum of the visible per-partition series.** Uncommitted partitions (the `-1` ones above) are excluded from both `kafka_consumergroup_lag_sum` and `kafka_consumergroup_current_offset_sum`, since folding a `-1` into a sum only drags it down for no useful meaning. A panel showing per-partition series next to the `_sum` will not reconcile — this is deliberate, not a bug.
- **`kafka_consumergroup_lag_sum` can be absent rather than `0`** if offset fetching fails for a whole topic during a cycle. Prefer `absent_over_time(...[5m])` over a bare `absent()` so a single bad collection cycle does not page on its own.
- **Internal topics are reported**, as in Kafka Exporter: internal topics such as `__consumer_offsets` and `__transaction_state` (Kafka 4.x has more, e.g. `__share_group_state`) have `kafka_topic_*` series. Set `STRIMZI_TOPIC_EXCLUDE_REGEX` to `__.*` to drop them, for example to save the ~50 × 8 per-partition series of `__consumer_offsets`.
- **Only consumer groups are reported**, both classic and KIP-848 (`group.protocol=consumer`) ones. Kafka Connect worker groups, share groups and KIP-1071 streams-protocol groups have no `kafka_consumergroup_*` series. Sink connectors and Kafka Streams applications on the classic protocol use ordinary consumer groups, so their lag is reported.
- **`sova_last_successful_collection_timestamp_seconds` is the staleness signal**, reading `0` before the first successful cycle. `time() - sova_last_successful_collection_timestamp_seconds` is the "is this exporter actually working" panel.
- **`sova_collection_failures_total` counts cycles that ended without publishing a snapshot.** Alert on `increase(sova_collection_failures_total[5m]) > 0`. Cycles interrupted by shutdown are not counted. `sova_collection_duration_seconds` is the duration of the last finished cycle, successful or failed.

---

## Configuration

| Environment variable                       | Default      | Description                                                                                                               |
|--------------------------------------------|--------------|---------------------------------------------------------------------------------------------------------------------------|
| `STRIMZI_GROUP_REGEX`                      | `.*`         | Consumer group include regex                                                                                              |
| `STRIMZI_GROUP_EXCLUDE_REGEX`              | *(none)*     | Consumer group exclude regex                                                                                              |
| `STRIMZI_TOPIC_REGEX`                      | `.*`         | Topic include regex                                                                                                       |
| `STRIMZI_TOPIC_EXCLUDE_REGEX`              | *(none)*     | Topic exclude regex                                                                                                       |
| `STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION` | *(required)* | Kafka client properties, one `key=value` per line; must contain `bootstrap.servers` (plus TLS, SASL, other client config) |
| `STRIMZI_METRICS_PORT`                     | `9404`       | Port for `/metrics` endpoint; must differ from `STRIMZI_MANAGEMENT_PORT`                                                  |
| `STRIMZI_MANAGEMENT_PORT`                  | `8080`       | Port for `/healthy` and `/ready` endpoints                                                                                |
| `STRIMZI_COLLECT_INTERVAL_MS`              | `30000`      | Metrics collection interval in milliseconds                                                                               |
| `STRIMZI_SHARD_COUNT`                      | `1`          | Number of Sova instances splitting one cluster's topics and consumer groups; see [Sharding](#sharding)                    |
| `STRIMZI_SHARD_INDEX`                      | —            | This instance's shard, from `0` to `STRIMZI_SHARD_COUNT - 1`; required when `STRIMZI_SHARD_COUNT` is greater than 1       |
| `STRIMZI_LOG_LEVEL`                        | `INFO`       | Root log level                                                                                                            |
| `STRIMZI_AC_LOG_LEVEL`                     | `WARN`       | Log level for the `org.apache.kafka` logger                                                                               |

### Timeouts

Each Admin call is bounded by `default.api.timeout.ms`. Sova does not set it, so the Kafka Admin client default of 60 s applies, raised to `request.timeout.ms` when that is larger.
To change it, put `default.api.timeout.ms=<ms>` in `STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION`; the value is validated by the Kafka client, and an invalid one fails Sova at startup.
If you set `default.api.timeout.ms` explicitly, keep it ≥ `request.timeout.ms`, otherwise the Admin client refuses to start.

A whole collection cycle is bounded by a deadline of 5 × that effective per-call timeout (300 s by default).
The deadline is a backstop for a cycle that never returns, not a way to detect a down cluster.
It is sized so that a slow but healthy cycle is never cut off: the longest branch makes 4 sequential Admin calls, and one more call is added as margin.
A cycle that misses the deadline is abandoned, logs a WARN, and counts in `sova_collection_failures_total`; the previous snapshot keeps being served.
A dead cluster is still counted as a failed cycle after about one API timeout, not the full deadline, because the first call in each branch fails on its own.

With sharding enabled, the deadline is 8 × the per-call timeout (480 s by default), because the consumer group branch can then wait for 3 more requests in sequence (see [Sharding](#sharding)).

### Sharding

One instance collects every topic and consumer group in each cycle.
On a cluster with very many partitions or consumer groups, a cycle can take longer than the collection interval, and one scrape becomes very large.
To split the work, run several instances against the same cluster with the same `STRIMZI_SHARD_COUNT` and a different `STRIMZI_SHARD_INDEX` each.
The include and exclude regexes must be the same on all of them.

- Each topic and each consumer group is reported by exactly one shard, chosen from its name alone (CRC-32 of the name, then [jump consistent hash](https://arxiv.org/abs/1406.2294)).
  Topics and groups are assigned independently, and instances do not talk to each other.
- `kafka_brokers` and `kafka_broker_info` are reported by shard `0` only.
- The include and exclude regexes apply first; sharding then splits what they select.
- Lag is complete on every shard: a group whose topic belongs to another shard still gets its lag series.
  Its shard fetches partition counts and latest offsets for those topics only, without reporting `kafka_topic_*` series for them.

Every Kafka series therefore comes from one instance, and a `sum()` over all instances counts each series once.
The `sova_*`, `process_*` and `jvm_*` families are exported by every instance.
A group's series and the `kafka_topic_*` series of its topic often come from different instances, so a query that joins them has to leave the instance labels out of the match, for example with `on (job, topic, partition)` when `job` identifies the Kafka cluster.

Two things limit what adding shards saves:

- Every shard still lists the topics and the consumer groups of the whole cluster in each cycle, and the topic listing carries the metadata of every partition.
- A shard looks up the partition metadata and latest offsets of the other shards' topics that its groups have committed offsets on.
  A topic consumed by groups of several shards is therefore looked up by each of those shards.

The describe and offset requests otherwise cover only a shard's own topics and groups.

A cycle fails when every lookup of one kind fails, and on a shard that can be a small set, down to a single topic whose partitions have no leader.
Two cases are not failures for the topics of other shards: a topic that no longer exists is skipped, and when none of their latest offsets can be read, the lag of their committed partitions is left out of that cycle and the cycle still counts as successful.
The second case shows only as a warning in the log and as `kafka_consumergroup_lag_sum` going absent for those topics, so alert on that as well (see the note on `absent_over_time` above).

A StatefulSet can set the index from the pod index label (Kubernetes 1.28 or newer):

```yaml
env:
  - name: STRIMZI_SHARD_COUNT
    value: "3"
  - name: STRIMZI_SHARD_INDEX
    valueFrom:
      fieldRef:
        fieldPath: metadata.labels['apps.kubernetes.io/pod-index']
```

Each index from `0` to `STRIMZI_SHARD_COUNT - 1` must run exactly once.
While a shard is down or restarting, its topics and groups have no series, and while shard `0` is down there are no broker series.
Every instance exports `sova_shard_index` and `sova_shards`, so a wrong set of instances can be alerted on.
In these expressions `job` stands for whatever label identifies the instances of one Kafka cluster:

```promql
# the number of instances is not the shard count
count by (job) (sova_shard_index) != max by (job) (sova_shards)
# the instances do not cover every index: one is missing while another runs twice
count by (job) (count_values by (job) ("index", sova_shard_index)) != max by (job) (sova_shards)
# instances disagree on the shard count
min by (job) (sova_shards) != max by (job) (sova_shards)
```

The first two are true while an instance restarts, and all three can be true for the whole rollout while the count is being changed, so give the alerts a `for` duration and silence them for a planned change of the count.
None of them can fire when every instance is down, and an instance that is up but failing its cycles keeps serving its last snapshot, so alert on `up` and on each instance's `sova_last_successful_collection_timestamp_seconds` as well.

Changing `STRIMZI_SHARD_COUNT` moves as few topics and groups as possible.
Going from `N` to `N + 1` moves about one name in `N + 1`, all of them to the new shard; removing the shard with the highest index returns exactly those names to the shards they came from.
No name moves between two shards that exist both before and after, so most series keep their instance.
Until every instance runs with the new count, the names that move are exported by two instances or by none, depending on the order in which the instances change:

- Adding a shard: the names that move are exported twice, not lost, if the new instance has completed a cycle before the others get the new count.
  When `replicas` and `STRIMZI_SHARD_COUNT` are raised in one change, a StatefulSet creates the new pod first and restarts the others once it is ready.
  `/ready` does not wait for a cycle, so to get that overlap set `minReadySeconds` to more than the time one cycle takes (`sova_collection_duration_seconds`) plus one scrape interval.
- Removing a shard: only the highest index can be removed.
  A StatefulSet stops that pod first when `replicas` and `STRIMZI_SHARD_COUNT` are lowered in one change, so its names have no series until the remaining pods have restarted with the new count.

### Health endpoints

`/healthy` is always 200 while the JVM can answer: a broken collection must not restart a pod that is still serving its last good snapshot.

`/ready` is also 200 while the JVM can answer.
Staleness is exposed as metrics instead: alert on `time() - sova_last_successful_collection_timestamp_seconds`.
Before the first cycle completes, `/metrics` serves an empty snapshot and that timestamp reads `0`.

---

## Development guide

See [development-docs/DEV_GUIDE.md](development-docs/DEV_GUIDE.md).

## Artifact attestations

Sova release archives are published with [GitHub artifact attestations](https://docs.github.com/en/actions/security-for-github-actions/using-artifact-attestations/using-artifact-attestations-to-establish-provenance-for-builds) containing [SLSA build provenance](https://slsa.dev/provenance/v1).
The attestations are signed keylessly with [Sigstore](https://www.sigstore.dev/) using the GitHub Actions OIDC identity, so no public key is needed to verify them.
They are created by the shared [Strimzi GitHub Actions](https://github.com/strimzi/github-actions) workflows, so the `--signer-repo strimzi/github-actions` option is required when verifying them.
You can verify them with the [GitHub CLI](https://cli.github.com/).

To verify a release archive downloaded from the GitHub release page:

```
gh attestation verify <release-archive> --repo strimzi/sova --signer-repo strimzi/github-actions
```

Each GitHub release also contains the attestation bundle `release-<version>.intoto.jsonl`.
You can use it to verify the archive without querying the GitHub Attestation API:

```
gh attestation verify <release-archive> --bundle release-<version>.intoto.jsonl --repo strimzi/sova --signer-repo strimzi/github-actions
```


## License
[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fstrimzi%2Fsova.svg?type=large)](https://app.fossa.com/projects/git%2Bgithub.com%2Fstrimzi%2Fsova?ref=badge_large)