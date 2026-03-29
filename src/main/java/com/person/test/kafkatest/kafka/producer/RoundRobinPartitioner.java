package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Kafka 轮询分区器实现
 *
 * <p><strong>核心原理：</strong>
 * 分区器决定消息发送到哪个分区。默认的 Kafka 分区器基于 key 的哈希值计算分区，
 * 相同 key 的消息会发送到相同分区。自定义分区器可以改变这一行为。
 *
 * <p><strong>轮询分区器策略：</strong>
 * - 依次向每个分区发送消息，实现负载均衡
 * - 忽略消息 key，直接按分区顺序轮询
 * - 适用于无状态消息，所有分区处理等价
 *
 * <p><strong>实现要点：</strong>
 * - 实现 Partitioner 接口
 * - partition() 方法返回分区号（0 到 numPartitions-1）
 * - close() 方法释放资源
 * - configure() 方法初始化配置
 *
 * <p><strong>生产环境使用场景：</strong>
 * - 消息不需要保序
 * - 需要均匀分散消息到各分区
 * - 基于业务规则的自定义路由（如根据地区、店铺等）
 *
 * @author MQ Learning
 */
public class RoundRobinPartitioner implements Partitioner {

    private final AtomicInteger counter = new AtomicInteger(0);

    /**
     * 计算消息的目标分区
     *
     * @param topic      主题名称
     * @param key        消息键（可为 null）
     * @param keyBytes   消息键的字节数组
     * @param value      消息体（可为 null）
     * @param valueBytes 消息体的字节数组
     * @param cluster   集群元信息，包含所有分区信息
     * @return 分区号
     */
    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        if (partitions == null || partitions.isEmpty()) {
            throw new IllegalStateException("No partitions for topic: " + topic);
        }

        int numPartitions = partitions.size();
        // 轮询分配：使用原子整数递增，然后取模得到分区号
        int partition = Math.abs(counter.getAndIncrement() % numPartitions);
        return partition;
    }

    /**
     * 关闭分区器，释放资源
     *
     * <p>当生产者关闭时会调用此方法
     */
    @Override
    public void close() {
        // 无需释放资源
    }

    /**
     * 初始化分区器
     *
     * @param configs 生产者配置
     */
    @Override
    public void configure(Map<String, ?> configs) {
        // 无特殊配置需求
    }
}
