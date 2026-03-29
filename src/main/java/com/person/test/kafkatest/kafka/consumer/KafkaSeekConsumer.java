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
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Kafka 消息追回（Seek）消费者
 *
 * <p><strong>核心原理：</strong>
 * Kafka 允许消费者通过 seek() 方法自由设置消费位置，实现消息追回。
 * 追回可以指定到某个 offset、时间戳、或第一条/最后一条消息。
 *
 * <p><strong>常见追回场景：</strong>
 * 1. 故障恢复：从上次提交的偏移量继续消费
 * 2. 数据重处理：从头开始重新消费所有消息
 * 3. 跳过错误消息：跳过导致错误的消息，从后续消息继续
 * 4. 定时追回：按时间戳追回到特定时间点
 * 5. 指定分区追回：只追回某个分区的消息
 *
 * <p><strong>seek() 方法说明：</strong>
 * - seek(topicPartition, offset): 跳转到指定 offset
 * - seekToBeginning(topicPartitions): 跳转到分区起始位置
 * - seekToEnd(topicPartitions): 跳转到分区末尾（最新消息之后）
 *
 * <p><strong>生产环境调优：</strong>
 * - 结合消费者拦截器记录消费位置
 * - 使用外部存储（DB）保存消费进度
 * - 实现跳过策略（如记录跳过消息的 offset）
 *
 * <p><strong>Rebalance 影响：</strong>
 * - Rebalance 前应提交当前消费位置
 * - Rebalance 后通过 seek() 恢复到正确位置
 * - 使用 ConsumerCoordinator.rebalance() 回调处理
 *
 * @author MQ Learning
 */
public class KafkaSeekConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final String groupId;

    /**
     * 创建消息追回消费者
     */
    public KafkaSeekConsumer(String bootstrapServers, String groupId) {
        this.groupId = groupId;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());

        this.consumer = new KafkaConsumer<>(props);
    }

    /**
     * 订阅主题
     */
    public void subscribe(Collection<String> topics) {
        consumer.subscribe(topics);
    }

    /**
     * 消费并追回到指定 offset
     *
     * @param startOffset 起始 offset
     * @param processor   消息处理器
     */
    public void consumeFromOffset(long startOffset, Consumer<ConsumerRecord<String, String>> processor) {
        try {
            // 等待分配分区
            consumer.poll(Duration.ofMillis(100));

            // 获取分配的分区
            Set<TopicPartition> assignment = consumer.assignment();
            if (assignment.isEmpty()) {
                System.err.println("No partitions assigned");
                return;
            }

            // 跳转到指定 offset
            for (TopicPartition partition : assignment) {
                consumer.seek(partition, startOffset);
                System.out.printf("[SEEK] Seeked to offset %d for partition %d%n",
                    startOffset, partition.partition());
            }

            // 开始消费
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 从头开始消费（追回所有消息）
     *
     * @param processor 消息处理器
     */
    public void consumeFromBeginning(Consumer<ConsumerRecord<String, String>> processor) {
        try {
            // 等待分配分区
            consumer.poll(Duration.ofMillis(100));

            Set<TopicPartition> assignment = consumer.assignment();
            if (assignment.isEmpty()) {
                System.err.println("No partitions assigned");
                return;
            }

            // 跳转到分区起始位置
            consumer.seekToBeginning(assignment);
            System.out.println("[SEEK] Seeked to beginning of all partitions");

            // 开始消费
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 跳过前 N 条消息
     *
     * @param skipCount 跳过的消息数
     * @param processor 消息处理器
     */
    public void skipAndConsume(long skipCount, Consumer<ConsumerRecord<String, String>> processor) {
        try {
            consumer.poll(Duration.ofMillis(100));

            Set<TopicPartition> assignment = consumer.assignment();
            if (assignment.isEmpty()) {
                return;
            }

            for (TopicPartition partition : assignment) {
                // 获取当前消费位置
                long currentPosition = consumer.position(partition);
                long newPosition = currentPosition + skipCount;

                // 跳过消息
                consumer.seek(partition, newPosition);
                System.out.printf("[SEEK] Skipped %d messages, seeked to offset %d for partition %d%n",
                    skipCount, newPosition, partition.partition());
            }

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 消费到指定 offset（不包括该 offset）
     *
     * @param endOffset 结束 offset
     * @param processor 消息处理器
     */
    public void consumeUntilOffset(long endOffset, Consumer<ConsumerRecord<String, String>> processor) {
        try {
            consumer.poll(Duration.ofMillis(100));

            Set<TopicPartition> assignment = consumer.assignment();
            if (assignment.isEmpty()) {
                return;
            }

            for (TopicPartition partition : assignment) {
                consumer.seek(partition, 0); // 从头开始
            }

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    if (record.offset() >= endOffset) {
                        System.out.printf("[SEEK] Reached end offset %d, stopping%n", endOffset);
                        return;
                    }
                    processor.accept(record);
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 重新消费特定分区的消息
     *
     * @param partition 分区号
     * @param fromOffset 起始 offset
     * @param toOffset   结束 offset
     * @param processor 消息处理器
     */
    public void replayPartition(int partition, long fromOffset, long toOffset,
                               Consumer<ConsumerRecord<String, String>> processor) {
        try {
            TopicPartition tp = new TopicPartition(
                consumer.assignment().iterator().next().topic(),
                partition
            );

            // 只订阅指定分区
            consumer.assign(Collections.singletonList(tp));

            // 跳转到起始 offset
            consumer.seek(tp, fromOffset);
            System.out.printf("[SEEK] Replaying partition %d from offset %d to %d%n",
                partition, fromOffset, toOffset);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    if (record.offset() > toOffset) {
                        System.out.printf("[SEEK] Finished replaying partition %d at offset %d%n",
                            partition, record.offset());
                        return;
                    }
                    processor.accept(record);
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 消费指定数量的消息后停止
     *
     * @param maxMessages 最大消息数
     * @param processor   消息处理器
     * @return 实际消费的消息数
     */
    public int consumeMessages(int maxMessages, Consumer<ConsumerRecord<String, String>> processor) {
        AtomicInteger consumed = new AtomicInteger(0);

        try {
            while (consumed.get() < maxMessages) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                    if (consumed.incrementAndGet() >= maxMessages) {
                        break;
                    }
                }
            }
        } finally {
            close();
        }

        return consumed.get();
    }

    /**
     * 获取消费者当前位置
     */
    public Map<TopicPartition, Long> getCurrentPositions() {
        Map<TopicPartition, Long> positions = new HashMap<>();
        Set<TopicPartition> assignment = consumer.assignment();

        for (TopicPartition partition : assignment) {
            positions.put(partition, consumer.position(partition));
        }

        return positions;
    }

    /**
     * 获取分区起始 offset
     */
    public Map<TopicPartition, Long> getBeginningOffsets() {
        Set<TopicPartition> assignment = consumer.assignment();
        return consumer.beginningOffsets(assignment);
    }

    /**
     * 获取分区末尾 offset
     */
    public Map<TopicPartition, Long> getEndOffsets() {
        Set<TopicPartition> assignment = consumer.assignment();
        return consumer.endOffsets(assignment);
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
