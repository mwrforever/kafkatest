package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Kafka 精确一次（Exactly-Once）语义消费者
 *
 * <p><strong>核心原理：</strong>
 * Kafka 的精确一次语义通过以下机制实现：
 * 1. 生产者幂等性（enable.idempotence=true）：防止消息重复发送
 * 2. 事务（transactional.id）：保证生产者和消费者的偏移量提交原子性
 * 3. 消费者事务隔离（isolation.level=read_committed）：消费事务内的消息
 *
 * <p><strong>Exactly-Once 语义的三种级别：</strong>
 *
 * | 语义 | 描述 | 重复消费 | 消息丢失 |
 * |------|------|---------|---------|
 * | At-Most-Once | 最多一次 | 可能 | 可能 |
 * | At-Least-Once | 至少一次 | 可能 | 不可能 |
 * | Exactly-Once | 精确一次 | 不可能 | 不可能 |
 *
 * <p><strong>Kafka Exactly-Once 实现方式：</strong>
 *
 * **方式一：事务 + 外部存储（推荐用于流处理）**
 * 1. 在同一事务中：写入处理结果 + 提交偏移量
 * 2. 使用外部存储（DB）保证幂等性
 * 3. 消费者读取消息 → 处理 → 在DB中原子性保存结果和偏移量
 *
 * **方式二：Kafka Streams 的 exactly-once**
 * 1. 使用 Kafka Streams 提供的 exactly-once API
 * 2. 自动处理事务和状态管理
 *
 * <p><strong>生产环境实现步骤：</strong>
 * 1. 生产者配置：enable.idempotence=true + transactional.id
 * 2. 消费者配置：isolation.level=read_committed
 * 3. 业务逻辑：在事务中执行：处理消息 + 提交偏移量
 *
 * <p><strong>注意事项：</strong>
 * - Exactly-Once 会显著降低吞吐量
 * - 仅适用于单消费者场景（多消费者需要外部协调）
 * - 事务超时时间需要合理配置
 *
 * @author MQ Learning
 */
public class KafkaExactlyOnceConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final KafkaProducer<String, String> producer;
    private final String transactionalId;
    private final String groupId;

    /**
     * 创建精确一次消费者
     *
     * @param bootstrapServers Kafka 地址
     * @param transactionalId  事务 ID（唯一标识）
     * @param groupId        消费者组 ID
     */
    public KafkaExactlyOnceConsumer(String bootstrapServers, String transactionalId, String groupId) {
        this.transactionalId = transactionalId;
        this.groupId = groupId;

        // 消费者配置
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // 关键：读取已提交的事务消息
        consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());
        // 禁用自动提交
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        this.consumer = new KafkaConsumer<>(consumerProps);

        // 生产者配置（用于写入处理结果）
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // 关键：开启幂等性
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // 关键：设置事务 ID
        producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);

        this.producer = new KafkaProducer<>(producerProps);
    }

    /**
     * 订阅主题
     */
    public void subscribe(Collection<String> topics) {
        consumer.subscribe(topics);
    }

    /**
     * 精确一次消费模式
     *
     * <p>消息处理和偏移量提交在同一事务中完成
     *
     * @param processor     消息处理器
     * @param resultTopic  结果写入的主题
     */
    public void consumeExactlyOnce(
            java.util.function.Function<ConsumerRecord<String, String>, String> processor,
            String resultTopic) {

        try {
            producer.initTransactions();

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                // 按分区处理
                for (TopicPartition partition : records.partitions()) {
                    List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);

                    producer.beginTransaction();

                    try {
                        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>();

                        for (ConsumerRecord<String, String> record : partitionRecords) {
                            // 处理消息
                            String result = processor.apply(record);

                            // 写入处理结果
                            if (result != null) {
                                ProducerRecord<String, String> resultRecord =
                                    new ProducerRecord<>(resultTopic, record.key(), result);
                                producer.send(resultRecord);
                            }

                            // 记录偏移量
                            offsetsToCommit.put(
                                new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1)
                            );
                        }

                        // 在事务中提交偏移量
                        producer.sendOffsetsToTransaction(offsetsToCommit, groupId);

                        // 提交事务
                        producer.commitTransaction();

                        System.out.printf("[EXACTLY-ONCE] Committed transaction with %d records for partition %d%n",
                            partitionRecords.size(), partition.partition());

                    } catch (Exception e) {
                        // 事务失败，中止事务
                        producer.abortTransaction();
                        System.err.printf("[EXACTLY-ONCE] Transaction aborted due to: %s%n", e.getMessage());
                        throw e;
                    }
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 精确一次消费（带幂等处理）
     *
     * <p>使用外部存储（内存 Map 模拟）记录已处理的偏移量
     *
     * @param processor 消息处理器
     */
    public void consumeWithIdempotence(
            java.util.function.Function<ConsumerRecord<String, String>, String> processor) {

        // 模拟外部存储：已处理的偏移量
        Map<TopicPartition, Long> processedOffsets = new ConcurrentHashMap<>();

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                for (TopicPartition partition : records.partitions()) {
                    List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);
                    long lastProcessedOffset = -1;

                    for (ConsumerRecord<String, String> record : partitionRecords) {
                        // 检查是否已处理（幂等性）
                        Long lastProcessed = processedOffsets.get(partition);
                        if (lastProcessed != null && record.offset() <= lastProcessed) {
                            System.out.printf("[EXACTLY-ONCE] Skipping already processed: offset=%d%n",
                                record.offset());
                            continue;
                        }

                        // 处理消息
                        processor.apply(record);
                        lastProcessedOffset = record.offset();
                    }

                    // 更新已处理偏移量
                    if (lastProcessedOffset >= 0) {
                        processedOffsets.put(partition, lastProcessedOffset);
                        // 手动提交偏移量
                        consumer.commitSync(Collections.singletonMap(
                            partition,
                            new OffsetAndMetadata(lastProcessedOffset + 1)
                        ));
                    }
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 验证消息是否被精确处理
     *
     * <p>使用 Set 记录已处理的消息 ID
     */
    public ProcessingValidator consumeWithValidation(
            java.util.function.Function<ConsumerRecord<String, String>, Boolean> processor) {
        ProcessingValidator validator = new ProcessingValidator();

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                for (TopicPartition partition : records.partitions()) {
                    List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);
                    for (ConsumerRecord<String, String> record : partitionRecords) {
                        // 生成消息唯一 ID
                        String messageId = String.format("%s-%d-%d",
                            record.topic(), record.partition(), record.offset());

                        boolean processed = processor.apply(record);
                        if (processed) {
                            validator.recordProcessed(messageId);
                        }
                    }
                }
            }
        } finally {
            close();
        }

    }

    /**
     * 关闭消费者和生产者
     */
    public void close() {
        try {
            consumer.close();
            producer.close();
        } catch (Exception e) {
            System.err.println("Error closing: " + e.getMessage());
        }
    }

    /**
     * 处理验证器
     */
    public static class ProcessingValidator {
        private final Set<String> processedIds = ConcurrentHashMap.newKeySet();
        private final AtomicInteger duplicateCount = new AtomicInteger(0);

        public void recordProcessed(String messageId) {
            if (!processedIds.add(messageId)) {
                duplicateCount.incrementAndGet();
                System.err.printf("[VALIDATOR] Duplicate detected: %s%n", messageId);
            }
        }

        public boolean isProcessed(String messageId) {
            return processedIds.contains(messageId);
        }

        public int getDuplicateCount() {
            return duplicateCount.get();
        }

        public int getProcessedCount() {
            return processedIds.size();
        }
    }
}
