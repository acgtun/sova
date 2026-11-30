/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics;

import java.time.Duration;
import java.util.Map;
import java.util.OptionalInt;

import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.instrumentation.jvm.JvmMetrics;
import io.prometheus.metrics.model.registry.MultiCollector;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.InfoSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import io.strimzi.sova.config.Shard;

/**
 * Holds the most recently collected {@link MetricSnapshot} in a {@code volatile} field and
 * registers a single {@link MultiCollector} with the Prometheus registry.
 *
 * <p>{@link #update(MetricSnapshot)} is one reference swap; every scrape reads that reference
 * once and builds all metric families from it via {@link MetricsSnapshotRenderer}. This makes a scrape
 * atomic — it reflects exactly one collection cycle — and makes series disappear when they
 * leave the cluster, because nothing is carried over from the previous call.
 *
 * <p>{@code sova_collection_failures_total}, {@code sova_collection_duration_seconds},
 * {@code sova_shard_index} and {@code sova_shards} are process-level series registered
 * directly on the registry, not part of {@link MetricSnapshot}, so invariant 6 (a scrape serves
 * exactly one cycle) applies only to the Kafka series.
 */
public class MetricsRegistry {
    /**
     * The Prometheus registry this instance collects into, and the one the {@code /metrics}
     * handler scrapes.
     *
     * <p>Deliberately not {@code PrometheusRegistry.defaultRegistry}: a JVM-global registry means
     * construction order decides whether anything else registered there survives, and the only
     * way to make repeated construction safe is to clear it, which silently drops whatever that
     * other party registered. Owning the instance makes both problems go away.
     */
    private final PrometheusRegistry prometheusRegistry = new PrometheusRegistry();

    /**
     * The most recently collected cycle. Written by {@link #update(MetricSnapshot)} and read once
     * per scrape; the single volatile reference swap is what makes a scrape atomic.
     */
    private volatile MetricSnapshot current;

    /**
     * The constant build-info family. Built once at construction; nothing about it changes
     * between scrapes.
     */
    private final InfoSnapshot infoSnapshot;

    private final Counter collectionFailures = Counter.builder()
        .name("sova_collection_failures")
        .help("Collection cycles that ended without publishing a snapshot")
        .build();

    private final Gauge collectionDuration = Gauge.builder()
        .name("sova_collection_duration_seconds")
        .help("Duration of the last finished collection cycle, successful or failed")
        .build();

    /**
     * Constructs the registry with the build metadata of the running application.
     *
     * @see #MetricsRegistry(BuildInfo)
     */
    public MetricsRegistry() {
        this(BuildInfo.load());
    }

    /**
     * Constructs the registry of an instance that does not share its cluster with other shards.
     *
     * @param buildInfo the build metadata to expose in {@code sova_build_info}
     * @see #MetricsRegistry(BuildInfo, Shard)
     */
    public MetricsRegistry(BuildInfo buildInfo) {
        this(buildInfo, Shard.SINGLE);
    }

    /**
     * Constructs the registry, registering the single {@link MultiCollector} plus the JVM and
     * process instrumentation.
     *
     * @param buildInfo the build metadata to expose in {@code sova_build_info}
     * @param shard     this instance's shard, exposed as {@code sova_shard_index} and
     *                  {@code sova_shards}. A shard that does not report the broker metrics
     *                  leaves {@code kafka_brokers} out before the first cycle too, rather than
     *                  reading 0 next to the shard that does report it
     */
    public MetricsRegistry(BuildInfo buildInfo, Shard shard) {
        // What a scrape serves before the first cycle completes: readiness does not wait for one.
        this.current = new MetricSnapshot(
            shard.ownsBrokerMetrics() ? OptionalInt.of(0) : OptionalInt.empty(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            0L);
        this.infoSnapshot = MetricsSnapshotRenderer.buildInfo(buildInfo);
        prometheusRegistry.register(this::collectSnapshots);
        prometheusRegistry.register(collectionFailures);
        prometheusRegistry.register(collectionDuration);
        registerConstant("sova_shard_index", "Index of the shard this instance reports, from 0", shard.index());
        registerConstant("sova_shards",
            "Number of shards the cluster's topics and consumer groups are split between", shard.count());
        // process_* and jvm_* families
        JvmMetrics.builder()
            .register(prometheusRegistry);
    }

    private void registerConstant(String name, String help, double value) {
        Gauge gauge = Gauge.builder().name(name).help(help).build();
        gauge.set(value);
        prometheusRegistry.register(gauge);
    }

    /**
     * @return the registry a scrape must read, for the {@code /metrics} handler to bind to
     */
    public PrometheusRegistry prometheusRegistry() {
        return prometheusRegistry;
    }

    /**
     * Publishes a freshly collected cycle.
     *
     * <p>One volatile reference write. A scrape reads that reference once and builds every family
     * from it, so a scrape always reflects exactly one cycle, and a series that left the cluster
     * leaves the scrape with it. Two overlapping cycles resolve to whichever wrote last — whole,
     * never blended — so no lock is needed here.
     *
     * @param snapshot the freshly collected metric values
     */
    public void update(MetricSnapshot snapshot) {
        current = snapshot;
    }

    /**
     * Records a finished collection cycle: sets the duration gauge and, when the cycle ended
     * without publishing a snapshot, increments the failure counter. Not called for a cycle
     * interrupted by shutdown.
     *
     * @param duration  how long the cycle ran
     * @param succeeded whether the cycle published a snapshot
     */
    public void recordCycle(Duration duration, boolean succeeded) {
        collectionDuration.set(duration.toNanos() / 1e9);
        if (!succeeded) {
            collectionFailures.inc();
        }
    }

    /**
     * @return wall-clock time the currently served snapshot was collected, epoch millis;
     * {@code 0} until the first cycle has completed
     */
    public long lastCollectedAtMs() {
        return current.collectedAtMs();
    }

    /**
     * Builds the families for one scrape from a single read of {@link #current}.
     *
     * @return the metric families to expose
     */
    private MetricSnapshots collectSnapshots() {
        return MetricsSnapshotRenderer.from(current, infoSnapshot);
    }

}
