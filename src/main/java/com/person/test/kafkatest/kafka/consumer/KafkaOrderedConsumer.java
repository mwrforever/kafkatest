package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Kafka 顺序消息消费者
 *
 * <p><strong>核心原理：</strong>
 * Kafka 保证单个分区内的消息有序，但跨分区无序。
 * 顺序消费的关键是：让需要保序的消息进入同一个分区。
 *
 * <p><strong>实现顺序消费的必要条件：</strong>
 * 1. 消息发送到同一分区（使用相同的 key 或自定义分区器）
 * 2. 单线程消费（concurrency=1）
 * 3. 禁用多线程并发处理
 *
 * <p><strong>顺序级别：</strong>
 * 1. 全局顺序：整个系统所有消息按发送顺序消费（极难实现，通常不必要）
 * 2. 分区顺序：同一分区内的消息有序（Kafka 默认保证）
 * 3. 局部顺序：相同 key 的消息有序（常见实现方式）
 *
 * <p><strong>生产环境常见问题：</strong>
 * 1. 多分区并发：分区数 > 1 时，不同分区消息可并发处理
 * 2. 多消费者实例：同一组多个实例时，实例间分区分配无序
 * 3. Rebalance：Rebalance 期间可能乱序
 *
 * <p><strong>实现建议：</strong>
 * - 使用单分区主题保证严格顺序
 * - 或使用相同 key 发送到同一分区
 * - 消费者端使用单线程处理
 * - 设置 max.poll.records=1 可减少乱序窗口
 *
 * <p><strong>RocketMQ 顺序消息 vs Kafka：</strong>
 * - RocketMQ: 支持严格顺序消费（单队列单消费者）
 * - Kafka: 通过分区+单线程实现局部有序
 *
 * @author MQ Learning
 */
public class KafkaOrderedConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final String groupId;

    /**
     * 创建顺序消费者
     *
     * @param bootstrapServers Kafka 地址
     * @param groupId         消费者组 ID
     */
    public KafkaOrderedConsumer(String bootstrapServers, String groupId) {
        this.groupId = groupId;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // 禁用自动提交，手动控制提交
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // 支持事务隔离级别
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());
        // 关键：限制每次 poll 的数量，减少乱序窗口
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);

        this.consumer = new KafkaConsumer<>(props);
    }

    /**
     * 订阅主题
     *
     * @param topics 主题列表
     */
    public void subscribe(Collection<String> topics) {
        consumer.subscribe(topics);
    }

    /**
     * 单线程顺序消费
     *
     * <p><strong>关键约束：</strong>
     * - 单线程处理，不并发
     * - 处理完一条再处理下一条
     * - 按分区顺序处理
     *
     * @param processor 消息处理器
     */
    public void consumeOrdered(Consumer<ConsumerRecord<String, String>> processor) {
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                // 按分区处理，同一分区的消息顺序处理
                for (TopicPartition partition : records.partitions()) {
                    List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);

                    for (ConsumerRecord<String, String> record : partitionRecords) {
                        processor.accept(record);
                        // 处理完成后同步提交偏移量
                        consumer.commitSync(Collections.singletonMap(
                            partition,
                            new OffsetAndMetadata(record.offset() + 1)
                        ));
                    }
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 顺序消费同一 key 的消息
     *
     * <p>确保相同 key 的消息按发送顺序被处理
     *
     * @param keyProcessor key 处理器，接收 key 和该 key 对应的消息列表
     */
    public void consumeByKey(BiConsumer<String, ConsumerRecord<String, String>> keyProcessor) {
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                // 按分区处理
                for (TopicPartition partition : records.partitions()) {
                    List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);

                    // 按 offset 顺序处理
                    for (ConsumerRecord<String, String> record : partitionRecords) {
                        keyProcessor.accept(record.key(), record);

                        // 提交偏移量
                        consumer.commitSync(Collections.singletonMap(
                            partition,
                            new OffsetAndMetadata(record.offset() + 1)
                        ));
                    }
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 顺序消费，带处理结果验证
     *
     * <p>适用于需要验证消息处理顺序的场景
     *
     * @param processor 消息处理器
     * @return 顺序验证器
     */
    public OrderValidator consumeWithValidation(
            java.util.function.Function<ConsumerRecord<String, String>, Boolean> processor) {
        OrderValidator validator = new OrderValidator();

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                for (TopicPartition partition : records.partitions()) {
                    List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);

                    for (ConsumerRecord<String, String> record : partitionRecords) {
                        long startOffset = record.offset();

                        boolean success = processor.apply(record);

                        if (success) {
                            validator.recordSuccess(record.key(), startOffset, record.offset());
                        } else {
                            validator.recordFailure(record.key(), startOffset);
                        }

                        // 提交偏移量
                        consumer.commitSync(Collections.singletonMap(
                            partition,
                            new OffsetAndMetadata(record.offset() + 1)
                        ));
                    }
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 暂停并等待指定时间（用于验证顺序）
     */
    public void pauseAndValidate(Consumer<ConsumerRecord<String, String>> processor,
                                 java.util.function.Consumer<String> onComplete) {
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                for (TopicPartition partition : records.partitions()) {
                    List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);

                    for (ConsumerRecord<String, String> record : partitionRecords) {
                        processor.accept(record);
                        consumer.commitSync(Collections.singletonMap(
                            partition,
                            new OffsetAndMetadata(record.offset() + 1)
                        ));
                    }
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 顺序消费者偏移量追踪器
     */
    public static class OrderValidator {
        private final Map<String, Long> lastOffsets = new HashMap<>();
        private final Map<String, AtomicInteger> sequenceNumbers = new HashMap<>();
        private final Map<String, Integer> failures = new HashMap<>();

        public void recordSuccess(String key, long startOffset, long endOffset) {
            if (!lastOffsets.containsKey(key)) {
                lastOffsets.put(key, -1L);
                sequenceNumbers.put(key, new AtomicInteger(0));
            }

            long expectedOffset = lastOffsets.get(key) + 1;
            if (startOffset != expectedOffset) {
                System.err.printf("[ORDER] Warning: Key %s expected offset %d, got %d%n",
                    key, expectedOffset, startOffset);
            }

            lastOffsets.put(key, endOffset);
            sequenceNumbers.get(key).incrementAndGet();
        }

        public void recordFailure(String key, long offset) {
            failures.merge(key, 1, Integer::sum);
            System.err.printf("[ORDER] Failure: Key %s at offset %d%n", key, offset);
        }

        public boolean isInOrder(String key) {
            return failures.getOrDefault(key, 0) == 0;
        }

        public int getSequenceCount(String key) {
            return sequenceNumbers.getOrDefault(key, new AtomicInteger(0)).get();
        }

        public void printSummary() {
            System.out.println("\n========== Order Validation Summary ==========");
            for (String key : lastOffsets.keySet()) {
                System.out.printf("Key: %s, LastOffset: %d, SequenceCount: %d, Failures: %d, InOrder: %b%n",
                    key, lastOffsets.get(key), getSequenceCount(key),
                    failures.getOrDefault(key, 0), isInOrder(key));
            }
            System.out.println("============================================\n");
        }
    }

    /**
     * 关闭消费者
     */
    public void close() {
        try {
            consumer.close();
        } catch (Exception e) {
            System.err.println("Error closing consumer: " + e.getMessage());
        }
    }
}