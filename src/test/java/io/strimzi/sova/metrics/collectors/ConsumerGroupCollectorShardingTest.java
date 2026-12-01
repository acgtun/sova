/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics.collectors;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import io.strimzi.sova.config.Shard;
import io.strimzi.sova.config.SovaConfig;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupStateKey;
import io.strimzi.sova.metrics.collectors.ConsumerGroupCollector.ConsumerGroupData;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for how {@code ConsumerGroupCollector.collect} splits groups and committed offsets
 * between shards, against a mocked AdminClient.
 */
@SuppressWarnings("checkstyle:ClassDataAbstractionCoupling")
class ConsumerGroupCollectorShardingTest {
    private static final Shard SHARD = new Shard(1, 3);

    /**
     * On a sharded instance a group's membership and state come from the group's shard, and its
     * committed offsets from each topic's shard, which has the high-water marks lag needs. Every
     * group's offsets are therefore fetched, and only those on this shard's topics kept.
     */
    @Test
    void shardedCollectDescribesOwnGroupsAndKeepsOffsetsOnOwnTopics() throws Exception {
        String ownGroup = nameOwnedBy("group-", true);
        String foreignGroup = nameOwnedBy("group-", false);
        String onlyForeignCommits = nameOwnedBy("other-group-", false);
        TopicPartition own = new TopicPartition(nameOwnedBy("topic-", true), 0);
        TopicPartition foreign = new TopicPartition(nameOwnedBy("topic-", false), 0);
        OffsetAndMetadata offset = new OffsetAndMetadata(7L);
        Admin admin = stubGroups(Map.of(
                ownGroup, Map.of(own, offset, foreign, offset),
                foreignGroup, Map.of(own, offset, foreign, offset),
                onlyForeignCommits, Map.of(foreign, offset)));

        ConsumerGroupData data = ConsumerGroupCollector.collect(admin, shardConfig());

        verify(admin).describeConsumerGroups(List.of(ownGroup));
        assertEquals(Map.of(ownGroup, 1), data.members(), "only the shard's own groups are described");
        assertEquals(Map.of(new ConsumerGroupStateKey(ownGroup, "Stable"), true), data.states());
        assertEquals(Map.of(ownGroup, Map.of(own, offset), foreignGroup, Map.of(own, offset)),
                data.committedOffsets(), "offsets of every group are kept on the shard's own topics only, "
                        + "and a group with none left is dropped");
    }

    /**
     * A shard can own none of the groups and still report their lag on its topics, without an
     * empty {@code describeConsumerGroups} request.
     */
    @Test
    void shardedCollectWithNoOwnGroupSkipsTheDescribe() throws Exception {
        String foreignGroup = nameOwnedBy("group-", false);
        TopicPartition own = new TopicPartition(nameOwnedBy("topic-", true), 0);
        Admin admin = stubGroups(Map.of(foreignGroup, Map.of(own, new OffsetAndMetadata(3L))));

        ConsumerGroupData data = ConsumerGroupCollector.collect(admin, shardConfig());

        verify(admin, never()).describeConsumerGroups(any());
        assertTrue(data.members().isEmpty());
        assertEquals(Map.of(foreignGroup, Map.of(own, new OffsetAndMetadata(3L))), data.committedOffsets());
    }

    /**
     * Without sharding the shard owns every name, so nothing may be filtered out.
     */
    @Test
    void unshardedCollectKeepsEveryGroupAndOffset() throws Exception {
        TopicPartition tp1 = new TopicPartition("t1", 0);
        TopicPartition tp2 = new TopicPartition("t2", 3);
        Map<String, Map<TopicPartition, OffsetAndMetadata>> committed = Map.of(
                "g1", Map.of(tp1, new OffsetAndMetadata(1L), tp2, new OffsetAndMetadata(2L)),
                "g2", Map.of(tp2, new OffsetAndMetadata(5L)));
        Admin admin = stubGroups(committed);

        ConsumerGroupData data = ConsumerGroupCollector.collect(admin, SovaConfig.forTesting("localhost:9092"));

        assertEquals(Map.of("g1", 1, "g2", 1), data.members());
        assertEquals(committed, data.committedOffsets());
    }

    private static SovaConfig shardConfig() {
        Map<String, String> env = Map.of(
                "STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION", "bootstrap.servers=localhost:9092",
                "STRIMZI_SHARD_COUNT", String.valueOf(SHARD.count()),
                "STRIMZI_SHARD_INDEX", String.valueOf(SHARD.index()));
        return new SovaConfig(env::get);
    }

    private static String nameOwnedBy(String prefix, boolean owned) {
        for (int i = 0; i < 1000; i++) {
            if (SHARD.owns(prefix + i) == owned) {
                return prefix + i;
            }
        }
        throw new AssertionError("no " + prefix + " name with owned=" + owned + " for " + SHARD);
    }

    /**
     * A mocked {@code Admin} listing the given groups, describing any of them as stable with one
     * member, and returning the given committed offsets for each.
     */
    private static Admin stubGroups(Map<String, Map<TopicPartition, OffsetAndMetadata>> committed) {
        ListGroupsResult listing = mock(ListGroupsResult.class);
        when(listing.valid()).thenReturn(KafkaFuture.completedFuture(committed.keySet().stream()
                .map(gid -> new GroupListing(gid, Optional.of(GroupType.CONSUMER), "consumer",
                        Optional.of(GroupState.STABLE)))
                .toList()));
        when(listing.errors()).thenReturn(KafkaFuture.completedFuture(List.of()));

        Admin admin = mock(Admin.class);
        when(admin.listGroups(any(ListGroupsOptions.class))).thenReturn(listing);
        when(admin.describeConsumerGroups(any())).thenAnswer(invocation -> {
            Map<String, KafkaFuture<ConsumerGroupDescription>> described = new HashMap<>();
            for (String gid : invocation.<Collection<String>>getArgument(0)) {
                described.put(gid, KafkaFuture.completedFuture(new ConsumerGroupDescription(gid, false,
                        List.of(new MemberDescription("m", "c", "h", new MemberAssignment(Set.of()))),
                        "range", GroupType.CONSUMER, GroupState.STABLE, Node.noNode(), Set.of(),
                        Optional.empty(), Optional.empty())));
            }
            DescribeConsumerGroupsResult result = mock(DescribeConsumerGroupsResult.class);
            when(result.describedGroups()).thenReturn(described);
            return result;
        });
        ListConsumerGroupOffsetsResult offsets = mock(ListConsumerGroupOffsetsResult.class);
        committed.forEach((gid, groupOffsets) ->
                when(offsets.partitionsToOffsetAndMetadata(gid)).thenReturn(KafkaFuture.completedFuture(groupOffsets)));
        when(admin.listConsumerGroupOffsets(anyMap())).thenReturn(offsets);
        return admin;
    }
}
