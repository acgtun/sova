# Changelog

## 0.2.0

- Add sharding: `STRIMZI_SHARD_COUNT` and `STRIMZI_SHARD_INDEX` split one cluster's topics and consumer groups between several Sova instances, each Kafka series reported by exactly one of them.
- Add the `sova_shard_index` and `sova_shards` metrics.

## 0.1.0

- Initial implementation of Kafka metrics reporter based on `kafka_exporter` upstream tool based on [SIP-158](https://github.com/strimzi/proposals/blob/main/158-kafka-exporter-re-implementation.md).