/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics.collectors;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.strimzi.sova.config.Shard;
import io.strimzi.sova.config.SovaConfig;
import io.strimzi.sova.integration.KafkaTestResourceManager;
import io.strimzi.sova.metrics.BuildInfo;
import io.strimzi.sova.metrics.MetricsRegistry;
import io.strimzi.sova.metrics.TestSnapshots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@SuppressWarnings("checkstyle:ClassDataAbstractionCoupling")
class MetricsCollectorIT {
    private static KafkaTestResourceManager kafkaManager;
    private static Admin admin;
    private static MetricsCollector collector;
    private static MetricsRegistry registry;
    private static String bootstrapServers;

    @BeforeAll
    static void startKafka() {
        kafkaManager = new KafkaTestResourceManager();
        kafkaManager.start();
        bootstrapServers = kafkaManager.getBootstrapServers();

        Properties adminProps = new Properties();
        adminProps.put("bootstrap.servers", bootstrapServers);
        admin = Admin.create(adminProps);

        SovaConfig config = SovaConfig.forTesting(bootstrapServers);
        registry = new MetricsRegistry();
        collector = new MetricsCollector(admin, registry, config);
    }

    @AfterAll
    static void stopKafka() {
        if (admin != null) {
            admin.close();
        }
        if (kafkaManager != null) {
            kafkaManager.stop();
        }
    }

    /**
     * The broker, topic and offset families all come out of the same cycle, so one topic and one
     * collection covers them: separate tests would only buy separate round trips to the broker.
     */
    @Test
    void brokerTopicAndOffsetMetricsReflectTheCluster() throws Exception {
        String topic = "test-partitions";
        admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1)))
                .all().get();
        produce(topic, 0, 10);

        collector.collectInternal();

        String scraped = scrape();
        assertMetricValue(scraped, "kafka_brokers", "1.0");
        // The broker id and address are not known up front, so check the shape and the value.
        assertMetricWithLabels(scraped, "kafka_broker_info", "address=\"", null);
        assertMetricWithLabels(scraped, "kafka_topic_partitions", "topic=\"" + topic + "\"} ", "3.0");
        assertMetricWithLabels(scraped, "kafka_topic_partition_leader",
                "partition=\"0\",topic=\"" + topic + "\"} ", null);
        assertMetricWithLabels(scraped, "kafka_topic_partition_replicas",
                "partition=\"1\",topic=\"" + topic + "\"} ", "1.0");
        assertMetricWithLabels(scraped, "kafka_topic_partition_in_sync_replica",
                "partition=\"2\",topic=\"" + topic + "\"} ", "1.0");
        assertMetricWithLabels(scraped, "kafka_topic_partition_current_offset",
                "partition=\"0\",topic=\"" + topic + "\"} ", "10.0");
        assertMetricWithLabels(scraped, "kafka_topic_partition_oldest_offset",
                "partition=\"0\",topic=\"" + topic + "\"} ", "0.0");
    }

    @Test
    void consumerGroupLagCalculated() throws Exception {
        String topic = "test-lag-topic";
        String group = "test-lag-group";
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                .all().get();

        produce(topic, 0, 20);
        commit(topic, 0, group, 15);
        collector.collectInternal();

        String scraped = scrape();
        assertMetricWithLabels(scraped, "kafka_consumergroup_current_offset",
                "consumergroup=\"test-lag-group\",partition=\"0\",topic=\"test-lag-topic\"} ", "15.0");
        assertMetricWithLabels(scraped, "kafka_consumergroup_lag",
                "consumergroup=\"test-lag-group\",partition=\"0\",topic=\"test-lag-topic\"} ", "5.0");
        assertMetricWithLabels(scraped, "kafka_consumergroup_lag_sum",
                "consumergroup=\"test-lag-group\",topic=\"test-lag-topic\"} ", "5.0");
        assertMetricWithLabels(scraped, "kafka_consumergroup_members",
                "consumergroup=\"test-lag-group\"} ", "0.0");
        // A group that only commits offsets, with no live member, is Empty
        assertMetricWithLabels(scraped, "kafka_consumergroup_state",
                "consumergroup=\"test-lag-group\",state=\"Empty\"} ", "1.0");
    }

    @Test
    void uncommittedPartitionExcludedFromLagSum() throws Exception {
        String topic = "test-uncommitted";
        String group = "test-uncommitted-group";
        admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1)))
                .all().get();

        produce(topic, 0, 10);
        produce(topic, 1, 10);

        // Only commit on partition 0
        commit(topic, 0, group, 5);

        collector.collectInternal();

        String scraped = scrape();
        // Partition 0: committed=5, latest=10, lag=5
        assertMetricWithLabels(scraped, "kafka_consumergroup_lag",
                "consumergroup=\"test-uncommitted-group\",partition=\"0\",topic=\"test-uncommitted\"} ", "5.0");
        // lag_sum counts only partition 0: the -1 sentinel is deliberately not summed
        assertMetricWithLabels(scraped, "kafka_consumergroup_lag_sum",
                "consumergroup=\"test-uncommitted-group\",topic=\"test-uncommitted\"} ", "5.0");

        // Partition 1 has no commit, but the group does consume this topic, so it reports -1
        // rather than dropping the series. The broker never tells us about this partition:
        // it is reconstructed from the topic's partition count.
        assertMetricWithLabels(scraped, "kafka_consumergroup_current_offset",
                "consumergroup=\"test-uncommitted-group\",partition=\"1\",topic=\"test-uncommitted\"} ", "-1.0");
        assertMetricWithLabels(scraped, "kafka_consumergroup_lag",
                "consumergroup=\"test-uncommitted-group\",partition=\"1\",topic=\"test-uncommitted\"} ", "-1.0");
        // current_offset_sum excludes the -1, so it is partition 0's offset alone
        assertMetricWithLabels(scraped, "kafka_consumergroup_current_offset_sum",
                "consumergroup=\"test-uncommitted-group\",topic=\"test-uncommitted\"} ", "5.0");
    }

    @Test
    void topicTheGroupNeverCommittedToProducesNoSeries() throws Exception {
        String consumed = "gate-consumed";
        String untouched = "gate-untouched";
        String group = "gate-group";
        admin.createTopics(List.of(
                new NewTopic(consumed, 1, (short) 1),
                new NewTopic(untouched, 1, (short) 1))).all().get();
        produce(consumed, 0, 5);
        produce(untouched, 0, 5);
        commit(consumed, 0, group, 2);

        collector.collectInternal();

        String scraped = scrape();
        assertTrue(scraped.contains("consumergroup=\"" + group + "\",partition=\"0\",topic=\"" + consumed + "\""),
                "the consumed topic must be reported. Scrape was:\n" + scraped);
        assertFalse(scraped.contains("consumergroup=\"" + group + "\",partition=\"0\",topic=\"" + untouched + "\""),
                "a topic the group has never committed to must produce no series at all. Scrape was:\n" + scraped);
    }

    @Test
    void topicIncludeAndExcludeRegexAreApplied() throws Exception {
        admin.createTopics(List.of(
                new NewTopic("filter-keep", 1, (short) 1),
                new NewTopic("filter-drop", 1, (short) 1),
                new NewTopic("filter-other-app", 1, (short) 1),
                new NewTopic("decoy-topic", 1, (short) 1))).all().get();

        MetricsRegistry filtered = collectWith(Map.of(
                "STRIMZI_TOPIC_REGEX", "filter-.*",
                "STRIMZI_TOPIC_EXCLUDE_REGEX", "filter-drop|filter-other-.*"));

        String scraped = TestSnapshots.scrape(filtered);
        assertTrue(scraped.contains("kafka_topic_partitions{topic=\"filter-keep\"}"),
                "an included topic must be reported. Scrape was:\n" + scraped);
        assertFalse(scraped.contains("topic=\"filter-drop\""),
                "an excluded topic must not be reported. Scrape was:\n" + scraped);
        assertFalse(scraped.contains("topic=\"filter-other-app\""),
                "an excluded topic must not be reported. Scrape was:\n" + scraped);
        assertFalse(scraped.contains("topic=\"decoy-topic\""),
                "a topic outside the include pattern must not be reported. Scrape was:\n" + scraped);
    }

    @Test
    void internalTopicsAreReported() throws Exception {
        String topic = "internal-report-topic";
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
        produce(topic, 0, 3);
        // A group commit is what creates __consumer_offsets.
        commit(topic, 0, "internal-report-group", 1);

        collector.collectInternal();

        String scraped = scrape();
        assertMetricWithLabels(scraped, "kafka_topic_partitions", "topic=\"__consumer_offsets\"} ", null);
        assertMetricWithLabels(scraped, "kafka_topic_partition_current_offset",
                "partition=\"0\",topic=\"__consumer_offsets\"} ", null);
        // Reporting the internal topic must not disturb the ordinary group's lag.
        assertMetricWithLabels(scraped, "kafka_consumergroup_lag",
                "consumergroup=\"internal-report-group\",partition=\"0\",topic=\"" + topic + "\"} ", "2.0");
        assertFalse(scraped.contains("consumergroup=\"internal-report-group\",partition=\"0\",topic=\"__consumer_offsets\""),
                "a group that never committed to __consumer_offsets must have no series on it");
    }

    @Test
    void internalTopicsCanBeExcludedByRegex() throws Exception {
        String topic = "internal-exclude-topic";
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
        commit(topic, 0, "internal-exclude-group", 0);

        MetricsRegistry filtered = collectWith(Map.of("STRIMZI_TOPIC_EXCLUDE_REGEX", "__.*"));

        String scraped = TestSnapshots.scrape(filtered);
        assertTrue(scraped.contains("kafka_topic_partitions{topic=\"" + topic + "\"}"),
                "an ordinary topic must still be reported. Scrape was:\n" + scraped);
        assertFalse(scraped.contains("topic=\"__consumer_offsets\""),
                "an excluded internal topic must not be reported. Scrape was:\n" + scraped);
    }

    @Test
    void groupIncludeAndExcludeRegexAreApplied() throws Exception {
        String topic = "group-filter-topic";
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
        produce(topic, 0, 5);
        commit(topic, 0, "grp-keep", 1);
        commit(topic, 0, "grp-drop", 1);
        commit(topic, 0, "decoy-group", 1);

        MetricsRegistry filtered = collectWith(Map.of(
                "STRIMZI_GROUP_REGEX", "grp-.*",
                "STRIMZI_GROUP_EXCLUDE_REGEX", "grp-drop"));

        String scraped = TestSnapshots.scrape(filtered);
        assertTrue(scraped.contains("kafka_consumergroup_members{consumergroup=\"grp-keep\"}"),
                "an included group must be reported. Scrape was:\n" + scraped);
        assertFalse(scraped.contains("consumergroup=\"grp-drop\""),
                "an excluded group must not be reported. Scrape was:\n" + scraped);
        assertFalse(scraped.contains("consumergroup=\"decoy-group\""),
                "a group outside the include pattern must not be reported. Scrape was:\n" + scraped);
    }

    /**
     * Shards split the work, not the output: together they must export exactly the series one
     * unsharded instance exports, each by one shard only. The groups commit to topics owned by
     * other shards, so this also covers lag computed from lag-only topic data.
     */
    @Test
    void shardsTogetherExportWhatOneInstanceExports() throws Exception {
        int shards = 3;
        int count = 6;
        for (int i = 0; i < count; i++) {
            admin.createTopics(List.of(new NewTopic("shard-topic-" + i, 2, (short) 1))).all().get();
            produce("shard-topic-" + i, 0, 10);
        }
        Set<String> crossShardCommits = new HashSet<>();
        for (int i = 0; i < count; i++) {
            String group = "shard-group-" + i;
            for (String topic : List.of("shard-topic-" + i, "shard-topic-" + (i + 1) % count)) {
                commit(topic, 0, group, 4);
                if (ownerOf(group, shards) != ownerOf(topic, shards)) {
                    crossShardCommits.add(group + "/" + topic);
                }
            }
        }
        assertFalse(crossShardCommits.isEmpty(), "the test needs a group whose topic another shard owns");

        Set<String> unsharded = shardSeries(TestSnapshots.scrape(collectWith(Map.of())));
        Set<String> union = new HashSet<>();
        int exported = 0;
        for (int i = 0; i < shards; i++) {
            String scraped = TestSnapshots.scrape(collectWith(shardEnv(i, shards)));
            Set<String> series = shardSeries(scraped);
            exported += series.size();
            union.addAll(series);
            assertEquals(i == 0, scraped.contains("kafka_brokers 1.0"),
                    "only shard 0 exports kafka_brokers. Shard " + i + " scrape was:\n" + scraped);
            assertEquals(i == 0, scraped.contains("kafka_broker_info{"),
                    "only shard 0 exports kafka_broker_info. Shard " + i + " scrape was:\n" + scraped);
        }

        assertEquals(unsharded, union);
        assertEquals(union.size(), exported, "a series was exported by more than one shard");
        String crossCommit = crossShardCommits.iterator().next();
        String group = crossCommit.substring(0, crossCommit.indexOf('/'));
        String topic = crossCommit.substring(crossCommit.indexOf('/') + 1);
        assertTrue(union.contains("kafka_consumergroup_lag{consumergroup=\"" + group
                + "\",partition=\"0\",topic=\"" + topic + "\"} 6.0"), "lag across shards is missing: " + union);
    }

    /**
     * A real broker must report a missing topic the way {@code collectForLag} expects, or a topic
     * deleted while a group of another shard still has offsets on it would fail that shard's cycle.
     */
    @Test
    void lagOnlyTopicThatDoesNotExistIsSkipped() throws Exception {
        assertTrue(TopicCollector.collectForLag(admin, Set.of("lag-only-topic-that-does-not-exist"))
                .topicPartitionCounts().isEmpty());
    }

    /**
     * With more shards than names, or narrow regexes, a shard can own no topic and no group. Its
     * cycle must still succeed, with empty Admin requests, and export no Kafka series for them.
     */
    @Test
    void shardThatOwnsNothingCompletesItsCycle() throws Exception {
        int shards = 2;
        String topic = "lonely-topic";
        String group = null;
        for (int i = 0; group == null && i < 1000; i++) {
            if (ownerOf("lonely-group-" + i, shards) == ownerOf(topic, shards)) {
                group = "lonely-group-" + i;
            }
        }
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
        produce(topic, 0, 10);
        commit(topic, 0, group, 4);
        Map<String, String> owner = new HashMap<>(shardEnv(ownerOf(topic, shards), shards));
        owner.put("STRIMZI_TOPIC_REGEX", topic);
        owner.put("STRIMZI_GROUP_REGEX", group);
        Map<String, String> other = new HashMap<>(owner);
        other.putAll(shardEnv(1 - ownerOf(topic, shards), shards));

        assertTrue(TestSnapshots.scrape(collectWith(owner)).contains("kafka_consumergroup_lag{consumergroup=\""
                + group + "\",partition=\"0\",topic=\"" + topic + "\"} 6.0"), "the owner reports both");
        String scraped = TestSnapshots.scrape(collectWith(other));

        // The cycle succeeded: collectWith throws when it does not.
        assertFalse(scraped.lines().anyMatch(line -> line.startsWith("kafka_topic_")
                || line.startsWith("kafka_consumergroup_")), "nothing to report. Scrape was:\n" + scraped);
    }

    /**
     * The group branch must look up only the reported topics of other shards. Looking up more
     * would not change a single exported series, only cost Admin requests, so no other test
     * would notice.
     */
    @Test
    void groupBranchLooksUpOnlyReportedTopicsOfOtherShards() throws Exception {
        int shards = 2;
        String group = "lookup-group";
        int shard = ownerOf(group, shards);
        String own = nameOwnedBy("lookup-own-", shard, shards);
        String foreign = nameOwnedBy("lookup-foreign-", 1 - shard, shards);
        String excluded = nameOwnedBy("lookup-excluded-", 1 - shard, shards);
        for (String topic : List.of(own, foreign, excluded)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
            commit(topic, 0, group, 0);
        }
        Map<String, String> env = new HashMap<>(shardEnv(shard, shards));
        env.put("STRIMZI_TOPIC_EXCLUDE_REGEX", "lookup-excluded-.*");
        Admin recording = mock(Admin.class, delegatesTo(admin));

        collectWith(recording, env);

        verify(recording, times(1).description("the other shard's topic is looked up once"))
                .describeTopics(naming(foreign));
        verify(recording, times(1).description("the own topic comes from the topic branch alone"))
                .describeTopics(naming(own));
        verify(recording, never().description("the two branches describe different topics"))
                .describeTopics(naming(own, foreign));
        verify(recording, never().description("an excluded topic has no lag series, so it is not looked up"))
                .describeTopics(naming(excluded));
    }

    // -- helpers --

    /**
     * Runs one collection cycle with extra variables and returns the registry it filled.
     */
    private static MetricsRegistry collectWith(Map<String, String> extraEnv) throws Exception {
        return collectWith(admin, extraEnv);
    }

    private static MetricsRegistry collectWith(Admin client, Map<String, String> extraEnv) throws Exception {
        Map<String, String> env = new HashMap<>(extraEnv);
        env.put("STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION", "bootstrap.servers=" + bootstrapServers);
        SovaConfig config = new SovaConfig(env::get);
        MetricsRegistry collected = new MetricsRegistry(BuildInfo.load(), config.getShard());
        new MetricsCollector(client, collected, config).collectInternal();
        return collected;
    }

    private static Map<String, String> shardEnv(int index, int count) {
        return Map.of("STRIMZI_SHARD_COUNT", String.valueOf(count), "STRIMZI_SHARD_INDEX", String.valueOf(index));
    }

    private static int ownerOf(String name, int shards) {
        for (int i = 0; i < shards; i++) {
            if (new Shard(i, shards).owns(name)) {
                return i;
            }
        }
        throw new AssertionError("no shard owns " + name);
    }

    /**
     * @return a matcher for a {@code describeTopics} request that names all of the given topics
     */
    private static Collection<String> naming(String... topics) {
        return argThat(request -> request.containsAll(List.of(topics)));
    }

    private static String nameOwnedBy(String prefix, int owner, int shards) {
        for (int i = 0; i < 1000; i++) {
            if (ownerOf(prefix + i, shards) == owner) {
                return prefix + i;
            }
        }
        throw new AssertionError("no " + prefix + " name owned by shard " + owner + " of " + shards);
    }

    /**
     * @return the sample lines of a scrape that belong to this test's topics and groups
     */
    private static Set<String> shardSeries(String scraped) {
        Set<String> series = new HashSet<>();
        for (String line : scraped.split("\n")) {
            if (!line.startsWith("#") && line.contains("\"shard-")) {
                series.add(line);
            }
        }
        return series;
    }

    private static void produce(String topic, int partition, int count)
            throws ExecutionException, InterruptedException {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < count; i++) {
                producer.send(new ProducerRecord<>(topic, partition, "key-" + i, "val-" + i)).get();
            }
        }
    }

    /**
     * The registry is replaced wholesale every cycle, so a topic deleted between two cycles must
     * be gone from the second scrape rather than linger with its last values.
     */
    @Test
    void deletedTopicDisappearsOnTheNextCycle() throws Exception {
        String topic = "test-deleted-topic";
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
        collector.collectInternal();
        assertMetricWithLabels(scrape(), "kafka_topic_partitions", "topic=\"" + topic + "\"} ", "1.0");

        admin.deleteTopics(List.of(topic)).all().get();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (admin.listTopics().names().get().contains(topic)) {
            assertTrue(System.nanoTime() < deadline, "topic " + topic + " was not deleted within 30 s");
            Thread.sleep(200);
        }
        collector.collectInternal();

        String scraped = scrape();
        assertFalse(scraped.contains("topic=\"" + topic + "\""),
                "a deleted topic must not be exported after the next cycle\n\nScraped output:\n" + scraped);
    }

    /**
     * A KIP-848 group ({@code group.protocol=consumer}) is described through
     * ConsumerGroupDescribe rather than DescribeGroups, so its member count and state must come
     * out the same as for a classic group.
     */
    @Test
    void consumerProtocolGroupReportsMembersAndState() throws Exception {
        String topic = "test-kip848-topic";
        String group = "test-kip848-group";
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.CONSUMER.name());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (consumer.assignment().isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "no partition assigned to the consumer within 30 s");
                consumer.poll(Duration.ofMillis(200));
            }
            consumer.commitSync();

            // Collect until the group has settled: with a broker-side assignor that runs
            // asynchronously, the first describe after assignment may still see it reconciling.
            String stableLine = "kafka_consumergroup_state{consumergroup=\"" + group + "\",state=\"Stable\"} 1.0";
            deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            do {
                collector.collectInternal();
                if (scrape().contains(stableLine)) {
                    break;
                }
                consumer.poll(Duration.ofMillis(200));
            } while (System.nanoTime() < deadline);
        }

        String scraped = scrape();
        assertMetricWithLabels(scraped, "kafka_consumergroup_members",
                "consumergroup=\"" + group + "\"} ", "1.0");
        assertMetricWithLabels(scraped, "kafka_consumergroup_state",
                "consumergroup=\"" + group + "\",state=\"Stable\"} ", "1.0");
    }

    /**
     * Commits an offset for a group without consuming anything or joining the group.
     */
    private static void commit(String topic, int partition, String group, int offset) {
        TopicPartition tp = new TopicPartition(topic, partition);
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.assign(List.of(tp));
            consumer.commitSync(Map.of(tp, new OffsetAndMetadata(offset)));
        }
    }

    private static String scrape() throws IOException {
        return TestSnapshots.scrape(registry);
    }

    /**
     * Asserts that an unlabelled metric has exactly the given value.
     */
    private static void assertMetricValue(String scraped, String metric, String value) {
        assertMetricWithLabels(scraped, metric, null, value);
    }

    /**
     * Asserts that a line exists for the metric whose labels start with {@code labels} and, when
     * {@code value} is not null, whose value equals it exactly. Comparing the whole last token
     * matters: {@code endsWith("5.0")} would also accept {@code 15.0} and {@code -5.0}.
     *
     * <p>End {@code labels} with the closing brace and a space to pin the full label set, so that
     * {@code topic="a"} cannot match {@code topic="a-b"}; pass {@code null} for an unlabelled
     * metric.
     */
    private static void assertMetricWithLabels(String scraped, String metric, String labels, String value) {
        String prefix = labels == null ? metric + " " : metric + "{" + labels;
        for (String line : scraped.split("\n")) {
            if (line.startsWith(prefix)
                    && (value == null || line.substring(line.lastIndexOf(' ') + 1).equals(value))) {
                return;
            }
        }
        throw new AssertionError("Expected metric '" + prefix + "' with value "
                + (value == null ? "<any>" : value) + "\n\nScraped output:\n" + scraped);
    }
}
