/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics.collectors;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;

import io.strimzi.sova.metrics.collectors.TopicCollector.TopicData;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link TopicCollector#collectForLag}, which a sharded instance uses for topics
 * its consumer groups commit to but another shard reports.
 */
class TopicCollectorLagOnlyTest {
    /**
     * A group still reports committed offsets for a topic for a moment after the topic is deleted.
     * Such a topic is not an error: without sharding it is never looked up, because it is not
     * listed. If it counted as a failed lookup, deleting the only lag-only topic of a shard would
     * fail that shard's cycle and raise the failure counter.
     */
    @Test
    void topicThatNoLongerExistsIsSkippedRatherThanFailingTheCycle() throws Exception {
        Admin admin = adminDescribing(Map.of("ghost", failed(new UnknownTopicOrPartitionException("gone"))));

        TopicData result = TopicCollector.collectForLag(admin, Set.of("ghost"));

        assertTrue(result.topicPartitionCounts().isEmpty());
        assertTrue(result.latestOffsets().isEmpty());
        verify(admin, never()).listOffsets(any());
    }

    @Test
    void lookupThatFailedForAnotherReasonStillFailsTheCycle() {
        Admin admin = adminDescribing(Map.of(
                "ghost", failed(new UnknownTopicOrPartitionException("gone")),
                "slow", failed(new TimeoutException("timed out"))));

        CollectionFailedException thrown = assertThrows(CollectionFailedException.class,
                () -> TopicCollector.collectForLag(admin, Set.of("ghost", "slow")));

        assertTrue(thrown.getMessage().contains("All 1 "),
                "the topic that is gone is not one of the failures, was: " + thrown.getMessage());
    }

    @Test
    void yieldsPartitionCountsAndLatestOffsetsOnly() throws Exception {
        TopicPartitionInfo p0 = partition(0);
        TopicPartitionInfo p1 = partition(1);
        Admin admin = adminDescribing(Map.of(
                "ghost", failed(new UnknownTopicOrPartitionException("gone")),
                "foreign", KafkaFuture.completedFuture(new TopicDescription("foreign", false, List.of(p0, p1)))));
        ListOffsetsResult offsets = mock(ListOffsetsResult.class);
        when(offsets.partitionResult(any())).thenReturn(
                KafkaFuture.completedFuture(new ListOffsetsResultInfo(50L, -1L, Optional.empty())));
        when(admin.listOffsets(any())).thenReturn(offsets);

        TopicData result = TopicCollector.collectForLag(admin, Set.of("ghost", "foreign"));

        assertEquals(Map.of("foreign", 2), result.topicPartitionCounts());
        assertEquals(Map.of(new TopicPartition("foreign", 0), 50L, new TopicPartition("foreign", 1), 50L),
                result.latestOffsets());
        assertTrue(result.partitions().isEmpty(), "no topology: no topic series are exported for these topics");
        assertTrue(result.earliestOffsets().isEmpty());
        // One request, for the latest offset of every partition and nothing else.
        verify(admin, times(1)).listOffsets(any());
        verify(admin).listOffsets(argThat(request -> request.keySet().equals(
                    Set.of(new TopicPartition("foreign", 0), new TopicPartition("foreign", 1)))
                && request.values().stream().allMatch(OffsetSpec.LatestSpec.class::isInstance)));
    }

    /**
     * This batch can be a single topic. If its partitions have no leader, every offset lookup
     * fails; failing the cycle for that would freeze everything else the instance reports. The
     * partition counts must survive, so that uncommitted partitions still report {@code -1}.
     */
    @Test
    void failureOfEveryOffsetLookupLeavesTheLagOutRatherThanFailingTheCycle() throws Exception {
        Admin admin = adminDescribing(Map.of("offline",
                KafkaFuture.completedFuture(new TopicDescription("offline", false, List.of(partition(0), partition(1))))));
        KafkaFutureImpl<ListOffsetsResultInfo> noLeader = new KafkaFutureImpl<>();
        noLeader.completeExceptionally(new TimeoutException("no leader"));
        ListOffsetsResult offsets = mock(ListOffsetsResult.class);
        when(offsets.partitionResult(any())).thenReturn(noLeader);
        when(admin.listOffsets(any())).thenReturn(offsets);

        TopicData result = TopicCollector.collectForLag(admin, Set.of("offline"));

        assertEquals(Map.of("offline", 2), result.topicPartitionCounts());
        assertTrue(result.latestOffsets().isEmpty());
    }

    @Test
    void noTopicsMakesNoAdminCall() throws Exception {
        Admin admin = mock(Admin.class);

        assertEquals(TopicData.EMPTY, TopicCollector.collectForLag(admin, Set.of()));

        verifyNoInteractions(admin);
    }

    private static TopicPartitionInfo partition(int partition) {
        Node leader = Node.noNode();
        return new TopicPartitionInfo(partition, leader, List.of(leader), List.of(leader));
    }

    private static Admin adminDescribing(Map<String, KafkaFuture<TopicDescription>> futures) {
        Admin admin = mock(Admin.class);
        DescribeTopicsResult described = mock(DescribeTopicsResult.class);
        when(described.topicNameValues()).thenReturn(futures);
        when(admin.describeTopics(anyCollection())).thenReturn(described);
        return admin;
    }

    private static KafkaFuture<TopicDescription> failed(Throwable cause) {
        KafkaFutureImpl<TopicDescription> future = new KafkaFutureImpl<>();
        future.completeExceptionally(cause);
        return future;
    }
}
