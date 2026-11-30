/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics.collectors;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.strimzi.sova.config.SovaConfig;
import io.strimzi.sova.metrics.MetricSnapshot.PartitionMetrics;

/**
 * Collects topic partition topology and offset metadata via {@code AdminClient}.
 */
final class TopicCollector {
    private static final Logger LOGGER = LoggerFactory.getLogger(TopicCollector.class);

    private TopicCollector() {
    }

    /**
     * Holds all topic-level collected data.
     *
     * <p>Topology is always present for every partition of this instance's own topics described
     * this cycle; offsets are not, because a partition whose {@code listOffsets} call failed is
     * dropped individually. Hence the separate maps rather than one wider value. Topics collected
     * only for lag have partition counts and latest offsets, and nothing else.
     *
     * @param topicPartitionCounts partition counts per topic
     * @param partitions           topology per partition
     * @param latestOffsets        latest (high-water-mark) offset per partition
     * @param earliestOffsets      earliest available offset per partition
     */
    record TopicData(Map<String, Integer> topicPartitionCounts,
                     Map<TopicPartition, PartitionMetrics> partitions,
                     Map<TopicPartition, Long> latestOffsets,
                     Map<TopicPartition, Long> earliestOffsets) {

        static final TopicData EMPTY = new TopicData(Map.of(), Map.of(), Map.of(), Map.of());

        /**
         * Adds the partition counts and high-water marks of topics collected only for lag.
         * The result is for {@code ConsumerGroupCollector.computeLag} alone: the topic series
         * must still come from this instance's own topics.
         *
         * @param lagOnly what {@link #collectForLag(Admin, Set)} returned
         * @return this data plus {@code lagOnly}'s partition counts and latest offsets
         */
        TopicData withLagTopics(TopicData lagOnly) {
            if (lagOnly.topicPartitionCounts().isEmpty()) {
                return this;
            }
            Map<String, Integer> counts = new HashMap<>(topicPartitionCounts);
            counts.putAll(lagOnly.topicPartitionCounts());
            Map<TopicPartition, Long> latest = new HashMap<>(latestOffsets);
            latest.putAll(lagOnly.latestOffsets());
            return new TopicData(counts, partitions, latest, earliestOffsets);
        }
    }

    private record OffsetData(Map<TopicPartition, Long> latest, Map<TopicPartition, Long> earliest) {
    }

    /**
     * Lists, describes, and collects offset data for the topics that match the configured
     * patterns and belong to this instance's shard.
     *
     * @param admin  Kafka AdminClient
     * @param config application configuration, carrying the compiled topic filters
     * @return topic partition topology and offset data
     * @throws ExecutionException        on AdminClient error
     * @throws InterruptedException      on thread interrupt
     * @throws CollectionFailedException if no topic or offset lookup in the cycle succeeded
     */
    static TopicData collect(Admin admin, SovaConfig config)
        throws ExecutionException, InterruptedException, CollectionFailedException {
        Set<String> allTopics = admin.listTopics(new ListTopicsOptions().listInternal(true))
            .names()
            .get();
        List<String> filtered = new ArrayList<>();
        for (String topic : allTopics) {
            if (CollectorUtils.matches(topic, config.getTopicPattern(),
                config.getTopicExcludePattern()) && config.getShard().owns(topic)) {
                filtered.add(topic);
            }
        }
        LOGGER.debug("Topics: {} total, {} after filtering and sharding", allTopics.size(), filtered.size());

        // Per-topic futures rather than allTopicNames(): a topic deleted between listTopics and
        // describeTopics must cost us that topic, not the whole cycle.
        Map<String, TopicDescription> descriptions =
            CollectorUtils.resolveAll(admin.describeTopics(filtered)
                .topicNameValues(), "topic");
        return buildTopicData(admin, descriptions);
    }

    /**
     * Collects what lag needs, and nothing else, for topics that another shard reports but that
     * this shard's consumer groups commit to: partition counts (for the {@code -1} of uncommitted
     * partitions) and high-water marks. No topology and no earliest offsets, since no topic series
     * is exported for these topics here.
     *
     * @param admin  Kafka AdminClient
     * @param topics topics to collect, possibly empty
     * @return partition counts and latest offsets, the other maps empty; a topic that no longer
     *         exists is left out, and so are the latest offsets when none could be read
     * @throws InterruptedException      on thread interrupt
     * @throws CollectionFailedException if topic lookups failed for another reason than the topic
     *                                   being gone, and none succeeded
     */
    static TopicData collectForLag(Admin admin, Set<String> topics)
        throws InterruptedException, CollectionFailedException {
        if (topics.isEmpty()) {
            return TopicData.EMPTY;
        }
        // These names come from committed offsets, which the broker drops only shortly after a
        // topic is deleted. A topic that is gone is therefore an expected answer and not a failed
        // lookup, which would fail the cycle when it is the only lag-only topic.
        Map<String, TopicDescription> descriptions = CollectorUtils.resolveAll(
            admin.describeTopics(topics).topicNameValues(), "lag-only topic",
            failure -> failure instanceof UnknownTopicOrPartitionException);
        if (descriptions.isEmpty()) {
            return TopicData.EMPTY;
        }

        Map<String, Integer> partitionCounts = new HashMap<>();
        Map<TopicPartition, OffsetSpec> latestReq = new HashMap<>();
        for (Map.Entry<String, TopicDescription> entry : descriptions.entrySet()) {
            List<TopicPartitionInfo> infos = entry.getValue().partitions();
            partitionCounts.put(entry.getKey(), infos.size());
            for (TopicPartitionInfo info : infos) {
                latestReq.put(new TopicPartition(entry.getKey(), info.partition()), OffsetSpec.latest());
            }
        }

        return new TopicData(partitionCounts, Map.of(), latestOffsetsForLag(admin, latestReq), Map.of());
    }

    private static Map<TopicPartition, Long> latestOffsetsForLag(Admin admin, Map<TopicPartition, OffsetSpec> request)
        throws InterruptedException {
        try {
            return resolveOffsets(admin.listOffsets(request), request.keySet(), "latest offset for lag-only partition");
        } catch (CollectionFailedException e) {
            // This batch can be one topic whose partitions have no leader. Failing the cycle for
            // that would freeze everything else this instance reports, so the lag of these topics
            // is left out instead, as it is for such partitions without sharding.
            LOGGER.warn("No latest offset for any of {} lag-only partitions this cycle, their lag is not reported: {}",
                request.size(), String.valueOf(e.getCause()));
            return Map.of();
        }
    }

    private static TopicData buildTopicData(Admin admin, Map<String, TopicDescription> descriptions)
        throws InterruptedException, CollectionFailedException {
        Map<String, Integer> partitionCounts = new HashMap<>();
        Map<TopicPartition, PartitionMetrics> partitions = new HashMap<>();

        for (Map.Entry<String, TopicDescription> entry : descriptions.entrySet()) {
            String topic = entry.getKey();
            List<TopicPartitionInfo> infos = entry.getValue()
                .partitions();
            partitionCounts.put(topic, infos.size());
            for (TopicPartitionInfo info : infos) {
                partitions.put(new TopicPartition(topic, info.partition()), partitionMetrics(info));
            }
        }

        OffsetData offsets = collectOffsets(admin, partitions.keySet());
        return new TopicData(partitionCounts, partitions, offsets.latest(), offsets.earliest());
    }

    static PartitionMetrics partitionMetrics(TopicPartitionInfo info) {
        int leaderId = info.leader() != null ? info.leader()
            .id() : -1;
        boolean preferred = !info.replicas()
            .isEmpty()
            && info.leader() != null
            && info.replicas()
            .get(0)
            .id() == info.leader()
            .id();
        boolean underReplicated = info.isr()
            .size() < info.replicas()
            .size();
        return new PartitionMetrics(leaderId, info.replicas()
            .size(), info.isr()
            .size(),
            preferred, underReplicated);
    }

    private static OffsetData collectOffsets(Admin admin, Set<TopicPartition> tps)
        throws InterruptedException, CollectionFailedException {
        Map<TopicPartition, OffsetSpec> latestReq = new HashMap<>();
        Map<TopicPartition, OffsetSpec> earliestReq = new HashMap<>();
        for (TopicPartition tp : tps) {
            latestReq.put(tp, OffsetSpec.latest());
            earliestReq.put(tp, OffsetSpec.earliest());
        }

        // Dispatch both requests before resolving either, so they overlap on the wire.
        ListOffsetsResult latest = admin.listOffsets(latestReq);
        ListOffsetsResult earliest = admin.listOffsets(earliestReq);

        return new OffsetData(resolveOffsets(latest, tps, "latest offset for partition"),
            resolveOffsets(earliest, tps, "earliest offset for partition"));
    }

    /**
     * Resolves one {@code listOffsets} result per partition, dropping the partitions that failed.
     *
     * @param result the dispatched request
     * @param tps    the partitions it was asked about
     * @param kind   what failed, for the debug log
     * @return offset per partition, missing the ones that failed
     * @throws InterruptedException      on thread interrupt
     * @throws CollectionFailedException if no partition's offset could be resolved
     */
    private static Map<TopicPartition, Long> resolveOffsets(ListOffsetsResult result,
                                                            Set<TopicPartition> tps, String kind)
        throws InterruptedException, CollectionFailedException {
        Map<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>> futures =
            new HashMap<>(tps.size());
        for (TopicPartition tp : tps) {
            futures.put(tp, result.partitionResult(tp));
        }

        Map<TopicPartition, Long> offsets = new HashMap<>(tps.size());
        CollectorUtils.resolveAll(futures, kind)
            .forEach((tp, info) -> offsets.put(tp, info.offset()));
        return offsets;
    }
}
