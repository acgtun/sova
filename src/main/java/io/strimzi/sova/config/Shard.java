/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.config;

import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

/**
 * Which slice of a cluster this instance reports when several Sova instances split it.
 *
 * <p>Every topic and every consumer group belongs to exactly one shard, decided by its name
 * alone, so instances need no coordination and a name never moves while the count is unchanged.
 *
 * @param index this instance's shard, from 0 to {@code count - 1}
 * @param count number of shards; 1 means the cluster is not split
 */
public record Shard(int index, int count) {
    /** The only shard of a cluster that is not split. */
    public static final Shard SINGLE = new Shard(0, 1);

    /**
     * @throws IllegalArgumentException if {@code count} is less than 1 or {@code index} is not
     *                                  from 0 to {@code count - 1}
     */
    public Shard {
        if (count < 1 || index < 0 || index >= count) {
            throw new IllegalArgumentException("Invalid shard " + index + " of " + count);
        }
    }

    /** @return whether more than one instance splits the cluster */
    public boolean isSharded() {
        return count > 1;
    }

    /**
     * @param name topic name or consumer group id
     * @return whether this instance reports it
     */
    public boolean owns(String name) {
        return count == 1 || shardOf(name, count) == index;
    }

    /**
     * Cluster-wide series ({@code kafka_brokers}, {@code kafka_broker_info}) are reported by one
     * shard only, so that every Kafka series comes from exactly one instance.
     *
     * @return whether this instance reports the broker metrics
     */
    public boolean ownsBrokerMetrics() {
        return index == 0;
    }

    /**
     * Maps a name to its shard: CRC-32 of the UTF-8 name, then jump consistent hash.
     *
     * <p>Both are fixed algorithms with no dependency on the JVM or a library version, so
     * instances of different Sova versions agree on the owner during a rolling update. Never
     * change either: it would move series between instances.
     *
     * @param name  topic name or consumer group id
     * @param count number of shards, at least 1
     * @return the shard that owns the name, from 0 to {@code count - 1}
     */
    static int shardOf(String name, int count) {
        CRC32 crc = new CRC32();
        crc.update(name.getBytes(StandardCharsets.UTF_8));
        return jumpHash(crc.getValue(), count);
    }

    /**
     * Jump consistent hash (Lamping and Veach, "A Fast, Minimal Memory, Consistent Hash
     * Algorithm").
     *
     * <p>Used rather than a plain modulo because of what happens when the count changes: going
     * from {@code n} to {@code n + 1} buckets moves only the keys that land in the new bucket and
     * leaves every other key where it was, where a modulo would move most of them.
     *
     * @param key     the key to place
     * @param buckets number of buckets, at least 1
     * @return the key's bucket, from 0 to {@code buckets - 1}
     */
    static int jumpHash(long key, int buckets) {
        long bucket = -1;
        long next = 0;
        while (next < buckets) {
            bucket = next;
            key = key * 2862933555777941757L + 1;
            next = (long) ((bucket + 1) * (0x1.0p31 / ((key >>> 33) + 1)));
        }
        return (int) bucket;
    }
}
