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
 * Kafka 手动提交消息消费者
 *
 * <p><strong>核心原理：</strong>
 * 手动提交允许应用程序控制何时提交消费偏移量，优于自动提交。
 *
 * <p><strong>提交方式：</strong>
 * 1. commitSync(): 同步提交，阻塞直到提交完成
 * 2. commitAsync(): 异步提交，不阻塞，可指定回调
 *
 * <p><strong>手动提交的优势：</strong>
 * 1. 可靠性：可以在消息处理完成后才提交
 * 2. 精确控制：可以按分区、按批次提交
 * 3. 避免重复：处理成功才提交，失败不提交（但需配合重试机制）
 *
 * <p><strong>生产环境调优：</strong>
 * - 设置 enable.auto.commit=false
 * - 设置 enable.auto.commit=false 后，默认 auto.commit.interval.ms 不生效
 * - 建议配合 AckMode.MANUAL 使用 Spring Kafka
 * - 合理设置提交频率，频繁提交影响性能，不频繁提交增加重复风险
 *
 * <p><strong>常见问题：</strong>
 * 1. 消息漏消费：处理消息后未提交就关闭消费者
 * 2. 消息重复消费：提交失败但已处理消息，下次 Rebalance 又重新消费
 * 3. Rebalance 时机提交：建议在 Rebalance 发生前提交
 *
 * @author MQ Learning
 */
public class KafkaManualCommitConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final String groupId;

    /**
     * 创建手动提交消费者
     *
     * @param bootstrapServers Kafka 地址
     * @param groupId          消费者组 ID
     */
    public KafkaManualCommitConsumer(String bootstrapServers, String groupId) {
        this.groupId = groupId;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // 禁用自动提交
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // 支持事务隔离级别
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());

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
     * 消费消息并手动同步提交
     *
     * <p><strong>流程：</strong>
     * 1. poll() 获取消息
     * 2. 处理消息
     * 3. commitSync() 同步提交偏移量
     *
     * @param maxPollRecords 单次最多处理消息数
     * @param processor      消息处理函数
     */
    public void consumeAndSyncCommit(int maxPollRecords, Consumer<ConsumerRecord<String, String>> processor) {
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                }

                // 处理完这批消息后，同步提交偏移量
                if (!records.isEmpty()) {
                    try {
                        // 提交最新一次 poll 回来的记录的偏移量
                        consumer.commitSync();
                        System.out.printf("[COMMIT] Synced commit for %d records%n", records.count());
                    } catch (CommitFailedException e) {
                        System.err.printf("[COMMIT] Sync commit failed: %s%n", e.getMessage());
                    }
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 消费消息并手动异步提交
     *
     * <p><strong>流程：</strong>
     * 1. poll() 获取消息
     * 2. 处理消息
     * 3. commitAsync() 异步提交，不阻塞
     *
     * @param processor 消息处理函数
     */
    public void consumeAndAsyncCommit(Consumer<ConsumerRecord<String, String>> processor) {
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                }

                // 异步提交
                if (!records.isEmpty()) {
                    consumer.commitAsync((offsets, exception) -> {
                        if (exception != null) {
                            System.err.printf("[COMMIT] Async commit failed: %s%n", exception.getMessage());
                        } else {
                            System.out.printf("[COMMIT] Async commit success for %d partitions%n",
                                offsets.size());
                        }
                    });
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 按分区手动提交偏移量
     *
     * <p>允许精确控制每个分区的提交进度
     *
     * @param processor 分区处理器，返回是否处理成功
     */
    public void consumeByPartition(BiConsumer<TopicPartition, List<ConsumerRecord<String, String>>> processor) {
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                // 按分区处理
                Map<TopicPartition, List<ConsumerRecord<String, String>>> recordsByPartition =
                    new HashMap<>();

                for (ConsumerRecord<String, String> record : records) {
                    recordsByPartition
                        .computeIfAbsent(new TopicPartition(record.topic(), record.partition()),
                            k -> new ArrayList<>())
                        .add(record);
                }

                // 处理每个分区
                for (Map.Entry<TopicPartition, List<ConsumerRecord<String, String>>> entry :
                     recordsByPartition.entrySet()) {
                    processor.accept(entry.getKey(), entry.getValue());
                }

                // 提交各分区偏移量
                Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
                for (Map.Entry<TopicPartition, List<ConsumerRecord<String, String>>> entry :
                     recordsByPartition.entrySet()) {
                    long lastOffset = entry.getValue().get(entry.getValue().size() - 1).offset();
                    // 提交的是下一条要消费的 offset，所以 +1
                    offsets.put(entry.getKey(), new OffsetAndMetadata(lastOffset + 1));
                }

                consumer.commitSync(offsets);
                System.out.printf("[COMMIT] Committed offsets for %d partitions%n", offsets.size());
            }
        } finally {
            close();
        }
    }

    /**
     * 消费指定数量的消息后提交
     *
     * @param batchSize 批次大小
     * @param processor 消息处理函数
     */
    public void consumeBatch(int batchSize, Consumer<List<ConsumerRecord<String, String>>> processor) {
        List<ConsumerRecord<String, String>> batch = new ArrayList<>();

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    batch.add(record);

                    if (batch.size() >= batchSize) {
                        // 处理满批次
                        processor.accept(new ArrayList<>(batch));
                        // 提交
                        consumer.commitSync();
                        System.out.printf("[COMMIT] Batch commit of %d records%n", batch.size());
                        batch.clear();
                    }
                }
            }
        } finally {
            // 处理剩余消息
            if (!batch.isEmpty()) {
                processor.accept(batch);
                consumer.commitSync();
            }
            close();
        }
    }

    /**
     * 手动单条提交
     *
     * <p>最精确的控制，适用于需要逐条确认的场景
     *
     * @param record 消息记录
     * @param success 处理是否成功
     */
    public void commitForRecord(ConsumerRecord<String, String> record, boolean success) {
        if (success) {
            TopicPartition partition = new TopicPartition(record.topic(), record.partition());
            OffsetAndMetadata metadata = new OffsetAndMetadata(record.offset() + 1);
            consumer.commitSync(Collections.singletonMap(partition, metadata));
            System.out.printf("[COMMIT] Committed record at offset %d%n", record.offset());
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