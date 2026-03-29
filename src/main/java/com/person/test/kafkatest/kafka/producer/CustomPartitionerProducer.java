package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Kafka 自定义分区策略生产者
 *
 * <p><strong>核心原理：</strong>
 * Kafka 默认使用 DefaultPartitioner，基于 key 的哈希值计算分区。
 * 可以通过配置 partitioner.class 来自定义分区策略。
 *
 * <p><strong>内置分区器：</strong>
 * 1. DefaultPartitioner（默认）：key 哈希 -> 分区；key 为 null 时轮询
 * 2. RoundRobinPartitioner：所有消息轮询分发到各分区
 * 3. UniformStickyPartitioner：类似 RoundRobin，但会尽量凑满批次后再发送
 *
 * <p><strong>自定义分区器使用方式：</strong>
 * 1. 实现 Partitioner 接口
 * 2. 在配置中设置 partitioner.class 为你的实现类
 *
 * <p><strong>生产调优：</strong>
 * - 自定义分区器需要是无状态的，以便并发调用
 * - 分区数的选择影响并行度和负载均衡
 * - 分区数不能动态减少
 *
 * @author MQ Learning
 */
public class CustomPartitionerProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    /**
     * 使用指定的分区器创建生产者
     *
     * @param bootstrapServers Kafka 地址
     * @param partitionerClass 自定义分区器类
     */
    public CustomPartitionerProducer(String bootstrapServers, Class<? extends Partitioner> partitionerClass) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.ACKS_CONFIG, "all");
        configs.put(ProducerConfig.RETRIES_CONFIG, 3);
        // 指定自定义分区器
        configs.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, partitionerClass.getName());

        ProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(configs);
        this.kafkaTemplate = new KafkaTemplate<>(factory);
    }

    /**
     * 使用轮询分区器创建生产者
     */
    public static CustomPartitionerProducer withRoundRobin(String bootstrapServers) {
        return new CustomPartitionerProducer(bootstrapServers, org.apache.kafka.clients.producer.RoundRobinPartitioner.class);
    }

    /**
     * 使用哈希分区器创建生产者
     */
    public static CustomPartitionerProducer withHash(String bootstrapServers) {
        // 使用默认分区器（基于key的哈希）
        return new CustomPartitionerProducer(bootstrapServers, org.apache.kafka.clients.producer.internals.DefaultPartitioner.class);
    }

    /**
     * 使用默认分区器创建生产者
     */
    public static CustomPartitionerProducer withDefault(String bootstrapServers) {
        return new CustomPartitionerProducer(bootstrapServers, org.apache.kafka.clients.producer.internals.DefaultPartitioner.class);
    }

    /**
     * 发送消息
     */
    public SendResult<String, String> send(String topic, String key, String value)
            throws ExecutionException, InterruptedException {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        return kafkaTemplate.send(record).get();
    }

    /**
     * 发送消息到指定分区
     */
    public SendResult<String, String> sendToPartition(String topic, int partition, String key, String value)
            throws ExecutionException, InterruptedException {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, partition, key, value);
        return kafkaTemplate.send(record).get();
    }

    public void close() {
        kafkaTemplate.destroy();
    }
}
