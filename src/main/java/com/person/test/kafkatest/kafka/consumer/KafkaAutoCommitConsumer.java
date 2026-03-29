package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * Kafka 自动提交消息消费者
 *
 * <p><strong>核心原理：</strong>
 * 自动提交模式下，Kafka 客户端按照 auto.commit.interval.ms 配置的周期自动提交偏移量。
 * 提交的是上一次 poll() 返回的最大偏移量，而非当前正在处理的消息偏移量。
 *
 * <p><strong>配置参数：</strong>
 * - enable.auto.commit=true: 开启自动提交（默认）
 * - auto.commit.interval.ms=5000: 自动提交间隔（默认 5 秒）
 *
 * <p><strong>工作流程：</strong>
 * 1. poll() 获取消息
 * 2. 处理消息
 * 3. 客户端在后台自动提交偏移量
 * 4. 下次 poll() 可能返回新消息
 *
 * <p><strong>自动提交 vs 手动提交：</strong>
 *
 * | 特性 | 自动提交 | 手动提交 |
 * |------|---------|---------|
 * | 可靠性 | 可能丢消息 | 精确控制 |
 * | 性能 | 略优 | 略差 |
 * | 重复消费风险 | 有 | 可避免 |
 * | 实现复杂度 | 简单 | 复杂 |
 *
 * <p><strong>自动提交的问题：</strong>
 * 1. 消息丢失：poll() 后处理失败，但已提交偏移量
 * 2. 消息重复：poll() 后崩溃，偏移量未提交，重平衡后重新消费
 * 3. Rebalance 干扰：提交时发生 Rebalance，可能导致偏移量不一致
 *
 * <p><strong>生产环境建议：</strong>
 * - 高可靠性场景：使用手动提交
 * - 高吞吐场景：可使用自动提交，但需接受重复消费
 * - 配合重试机制：处理失败的消息放入重试队列或死信队列
 * - 监控提交进度：观察 auto.commit.interval.ms 是否合理
 *
 * @author MQ Learning
 */
public class KafkaAutoCommitConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final String groupId;
    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * 创建自动提交消费者
     *
     * @param bootstrapServers Kafka 地址
     * @param groupId         消费者组 ID
     */
    public KafkaAutoCommitConsumer(String bootstrapServers, String groupId) {
        this.groupId = groupId;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // 开启自动提交（默认 true，可不设置）
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        // 自动提交间隔（毫秒）
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // 可选：设置事务隔离级别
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
     * 消费消息（自动提交）
     *
     * <p>消息会被自动提交到 Kafka，提交间隔由 auto.commit.interval.ms 控制
     *
     * @param processor 消息处理函数
     */
    public void consume(Consumer<ConsumerRecord<String, String>> processor) {
        running.set(true);
        try {
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                }

                if (!records.isEmpty()) {
                    System.out.printf("[AUTO-COMMIT] Polled %d records, auto-commit will happen in background%n",
                        records.count());
                }
            }
        } finally {
            close();
        }
    }

    /**
     * 消费消息，带统计信息
     *
     * @param processor 消息处理函数
     * @return 统计信息
     */
    public ConsumptionStats consumeWithStats(Consumer<ConsumerRecord<String, String>> processor) {
        running.set(true);
        ConsumptionStats stats = new ConsumptionStats();

        try {
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        processor.accept(record);
                        stats.recordSuccess();
                    } catch (Exception e) {
                        stats.recordFailure();
                        System.err.printf("[ERROR] Processing failed: %s%n", e.getMessage());
                    }
                }

                if (!records.isEmpty()) {
                    System.out.printf("[AUTO-COMMIT] Stats: %s%n", stats);
                }
            }
        } finally {
            close();
        }

        return stats;
    }

    /**
     * 消费指定数量消息后停止
     *
     * @param count    消息数量
     * @param processor 消息处理函数
     * @return 实际消费的消息数
     */
    public int consumeAndStop(int count, Consumer<ConsumerRecord<String, String>> processor) {
        running.set(true);
        AtomicInteger consumed = new AtomicInteger(0);

        try {
            while (running.get() && consumed.get() < count) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                    if (consumed.incrementAndGet() >= count) {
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
     * 暂停消费
     *
     * <p>暂停后不再 poll 消息，但已 poll 的消息仍会被处理
     */
    public void pause() {
        consumer.pause(consumer.assignment());
        System.out.println("[AUTO-COMMIT] Consumer paused");
    }

    /**
     * 恢复消费
     */
    public void resume() {
        consumer.resume(consumer.assignment());
        System.out.println("[AUTO-COMMIT] Consumer resumed");
    }

    /**
     * 立即触发自动提交（同步等待）
     */
    public void commitNow() {
        consumer.commitSync();
        System.out.println("[AUTO-COMMIT] Manual sync commit triggered");
    }

    /**
     * 停止消费
     */
    public void stop() {
        running.set(false);
    }

    /**
     * 关闭消费者
     */
    public void close() {
        running.set(false);
        try {
            consumer.close();
        } catch (Exception e) {
            System.err.println("Error closing consumer: " + e.getMessage());
        }
    }

    /**
     * 消费统计信息
     */
    public static class ConsumptionStats {
        private final AtomicInteger successCount = new AtomicInteger(0);
        private final AtomicInteger failureCount = new AtomicInteger(0);
        private long startTime = System.currentTimeMillis();

        public void recordSuccess() {
            successCount.incrementAndGet();
        }

        public void recordFailure() {
            failureCount.incrementAndGet();
        }

        public int getSuccessCount() {
            return successCount.get();
        }

        public int getFailureCount() {
            return failureCount.get();
        }

        public int getTotalCount() {
            return successCount.get() + failureCount.get();
        }

        public double getSuccessRate() {
            int total = getTotalCount();
            return total > 0 ? 100.0 * successCount.get() / total : 0;
        }

        public long getElapsedTime() {
            return System.currentTimeMillis() - startTime;
        }

        @Override
        public String toString() {
            return String.format(
                "ConsumptionStats{total=%d, success=%d, failure=%d, successRate=%.2f%%, elapsed=%dms}",
                getTotalCount(), getSuccessCount(), getFailureCount(), getSuccessRate(), getElapsedTime()
            );
        }
    }
}
