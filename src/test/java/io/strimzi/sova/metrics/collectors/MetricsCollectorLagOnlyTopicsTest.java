/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics.collectors;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.strimzi.sova.config.Shard;
import io.strimzi.sova.config.SovaConfig;
import io.strimzi.sova.metrics.MetricsRegistry;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Which topics a sharded instance looks up only for lag. Looking up too many would not change a
 * single exported series, only cost Admin requests. That the group branch applies this rule is
 * checked against a broker in {@code MetricsCollectorIT}.
 */
class MetricsCollectorLagOnlyTopicsTest {
    private static final int SHARDS = 3;
    private static final Shard SHARD = new Shard(1, SHARDS);

    @Test
    void onlyReportedTopicsOfOtherShardsAreLookedUpForLag() {
        MetricsCollector collector = collector(Map.of("STRIMZI_TOPIC_EXCLUDE_REGEX", "excluded-.*"));

        assertTrue(collector.collectedOnlyForLag(topicOwnedBy(SHARD, false, "orders-")),
                "a topic another shard reports is looked up for lag");
        assertFalse(collector.collectedOnlyForLag(topicOwnedBy(SHARD, true, "orders-")),
                "an own topic already comes from the topic branch");
        assertFalse(collector.collectedOnlyForLag(topicOwnedBy(SHARD, false, "excluded-")),
                "an excluded topic has no lag series, so it is not looked up");
    }

    private static MetricsCollector collector(Map<String, String> extraEnv) {
        Map<String, String> env = new HashMap<>(extraEnv);
        env.put("STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION", "bootstrap.servers=localhost:9092");
        env.put("STRIMZI_SHARD_COUNT", String.valueOf(SHARD.count()));
        env.put("STRIMZI_SHARD_INDEX", String.valueOf(SHARD.index()));
        SovaConfig config = new SovaConfig(env::get);
        return new MetricsCollector(null, new MetricsRegistry(), config);
    }

    private static String topicOwnedBy(Shard shard, boolean owned, String prefix) {
        for (int i = 0; i < 1000; i++) {
            if (shard.owns(prefix + i) == owned) {
                return prefix + i;
            }
        }
        throw new AssertionError("no " + prefix + " topic with owned=" + owned + " for " + shard);
    }
}
