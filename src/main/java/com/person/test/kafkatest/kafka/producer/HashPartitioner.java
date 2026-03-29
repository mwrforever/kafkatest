package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.utils.Utils;

import java.util.List;
import java.util.Map;

/**
 * 基于消息体内容哈希的分区器
 *
 * <p><strong>核心原理：</strong>
 * 不使用 key 的哈希，而是使用 value 的哈希来决定分区。
 * 这样相同内容的消息会发送到相同分区。
 *
 * <p><strong>适用场景：</strong>
 * - 消息去重场景（相同内容去重）
 * - 需要将相同内容发送到同一分区处理
 *
 * @author MQ Learning
 */
public class HashPartitioner implements Partitioner {

    /**
     * 使用消息体的哈希值计算分区
     */
    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        if (partitions == null || partitions.isEmpty()) {
            throw new IllegalStateException("No partitions for topic: " + topic);
        }

        int numPartitions = partitions.size();

        // 如果没有 valueBytes，使用 keyBytes
        if (valueBytes == null) {
            throw new IllegalArgumentException("Need value to compute partition");
        }

        // 使用 murmur2 算法计算哈希（与 Kafka 默认一致）
        int hash = Utils.murmur2(valueBytes);
        return Math.abs(hash % numPartitions);
    }

    @Override
    public void close() {
    }

    @Override
    public void configure(Map<String, ?> configs) {
    }
}
