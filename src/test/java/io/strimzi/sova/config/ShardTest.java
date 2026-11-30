/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.config;

import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardTest {
    @Test
    void singleShardOwnsEverything() {
        assertFalse(Shard.SINGLE.isSharded());
        assertTrue(Shard.SINGLE.ownsBrokerMetrics());
        assertTrue(Shard.SINGLE.owns("any-topic"));
        assertTrue(Shard.SINGLE.owns(""));
    }

    @Test
    void onlyShardZeroOwnsTheBrokerMetrics() {
        assertTrue(new Shard(0, 3).ownsBrokerMetrics());
        assertFalse(new Shard(1, 3).ownsBrokerMetrics());
        assertFalse(new Shard(2, 3).ownsBrokerMetrics());
    }

    @ParameterizedTest
    @CsvSource({"0, 0", "-1, 3", "3, 3", "0, -1"})
    void rejectsAnIndexOutsideTheCount(int index, int count) {
        assertThrows(IllegalArgumentException.class, () -> new Shard(index, count));
    }

    /**
     * The reference values published with the algorithm's common implementations. A port that
     * gets the unsigned shift or the floating-point step wrong fails here.
     */
    @ParameterizedTest
    @CsvSource({
        "1, 1, 0",
        "42, 57, 43",
        "3735883980, 1, 0",
        "3735883980, 666, 361",
        "256, 1024, 520"})
    void jumpHashMatchesTheReferenceValues(long key, int buckets, int expected) {
        assertEquals(expected, Shard.jumpHash(key, buckets));
    }

    static Stream<Arguments> pinnedOwners() {
        return Stream.of(
                Arguments.of("orders", new int[] {1, 1, 1, 1}),
                Arguments.of("payments", new int[] {1, 2, 2, 7}),
                Arguments.of("__consumer_offsets", new int[] {0, 0, 0, 0}),
                Arguments.of("my-group", new int[] {0, 2, 2, 5}),
                Arguments.of("\u65e5\u672c\u8a9e-topic", new int[] {1, 1, 1, 1}));
    }

    /**
     * The owner of a name is part of the contract between instances: two Sova versions running
     * side by side during a rolling update must agree on it. These values were computed outside
     * this code base (zlib CRC-32, then jump hash) and must never change.
     */
    @ParameterizedTest
    @MethodSource("pinnedOwners")
    void ownerOfANameNeverChanges(String name, int[] ownerOf2348Shards) {
        assertEquals(ownerOf2348Shards[0], Shard.shardOf(name, 2), name + " of 2");
        assertEquals(ownerOf2348Shards[1], Shard.shardOf(name, 3), name + " of 3");
        assertEquals(ownerOf2348Shards[2], Shard.shardOf(name, 4), name + " of 4");
        assertEquals(ownerOf2348Shards[3], Shard.shardOf(name, 8), name + " of 8");
    }

    /**
     * Every name must be reported by exactly one shard, or a series is either lost or exported
     * twice. {@code owns} compares one hash with the index, so this holds by construction and the
     * count only guards a rewrite of {@code owns}. The spread is checked loosely: it only guards
     * against a hash that piles names onto one shard.
     */
    @Test
    void everyNameIsOwnedByExactlyOneShard() {
        int shards = 4;
        int names = 10_000;
        int[] owned = new int[shards];
        for (int n = 0; n < names; n++) {
            String name = "orders-" + n;
            int owners = 0;
            for (int i = 0; i < shards; i++) {
                if (new Shard(i, shards).owns(name)) {
                    owners++;
                    owned[i]++;
                }
            }
            assertEquals(1, owners, "owners of " + name);
        }
        for (int i = 0; i < shards; i++) {
            assertTrue(owned[i] > names / shards * 0.9 && owned[i] < names / shards * 1.1,
                    "shard " + i + " owns " + owned[i] + " of " + names);
        }
    }

    /**
     * Adding a shard must only hand names to the new shard, so that every other series stays on
     * the instance that already exports it.
     */
    @Test
    void addingAShardOnlyMovesNamesToTheNewShard() {
        for (int count = 1; count < 12; count++) {
            int moved = 0;
            int names = 5_000;
            for (int n = 0; n < names; n++) {
                String name = "group-" + n;
                int before = Shard.shardOf(name, count);
                int after = Shard.shardOf(name, count + 1);
                if (after != before) {
                    assertEquals(count, after, name + " moved between existing shards at " + count);
                    moved++;
                }
            }
            double expected = names / (double) (count + 1);
            assertTrue(moved > expected * 0.8 && moved < expected * 1.2,
                    moved + " names moved going from " + count + " to " + (count + 1) + " shards");
        }
    }
}
