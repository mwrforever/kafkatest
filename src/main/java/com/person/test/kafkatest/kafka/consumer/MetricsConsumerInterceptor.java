package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerInterceptor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 消费者指标拦截器 - 监控消费指标
 *
 * <p><strong>监控指标：</strong>
 * - 消息数量
 * - 消费延迟（消息创建到消费的时间差）
 * - 各主题/分区的消费进度
 * - 消息大小
 *
 * @author MQ Learning
 */
public class MetricsConsumerInterceptor implements ConsumerInterceptor<String, String> {

    private final Map<TopicPartition, PartitionMetrics> partitionMetrics = new ConcurrentHashMap<>();
    private long startTime;

    @Override
    public ConsumerRecords<String, String> onConsume(ConsumerRecords<String, String> records) {
        Instant now = Instant.now();

        for (ConsumerRecord<String, String> record : records) {
            TopicPartition tp = new TopicPartition(record.topic(), record.partition());

            PartitionMetrics metrics = partitionMetrics.computeIfAbsent(tp, k -> new PartitionMetrics());
            metrics.incrementMessageCount();
            metrics.addMessageSize(record.serializedValueSize());

            // 计算消费延迟
            if (record.timestamp() > 0) {
                Duration latency = Duration.between(
                    Instant.ofEpochMilli(record.timestamp()),
                    now
                );
                metrics.addLatency(latency.toMillis());
            }
        }

        return records;
    }

    @Override
    public void onCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
            TopicPartition tp = entry.getKey();
            PartitionMetrics metrics = partitionMetrics.get(tp);
            if (metrics != null) {
                metrics.setLastCommittedOffset(entry.getValue().offset());
            }
        }
    }

    @Override
    public void close() {
        printSummary();
    }

    @Override
    public void configure(Map<String, ?> configs) {
        startTime = System.currentTimeMillis();
    }

    private void printSummary() {
        System.out.println("\n========== Consumer Metrics Summary ==========");
        System.out.printf("Total runtime: %d ms%n", System.currentTimeMillis() - startTime);

        long totalMessages = 0;
        long totalBytes = 0;

        for (Map.Entry<TopicPartition, PartitionMetrics> entry : partitionMetrics.entrySet()) {
            TopicPartition tp = entry.getKey();
            PartitionMetrics metrics = entry.getValue();

            System.out.printf("%nTopic: %s, Partition: %d%n", tp.topic(), tp.partition());
            System.out.printf("  Messages: %d%n", metrics.getMessageCount());
            System.out.printf("  Bytes: %d%n", metrics.getTotalBytes());
            System.out.printf("  Avg Latency: %.2f ms%n", metrics.getAverageLatency());
            System.out.printf("  Max Latency: %d ms%n", metrics.getMaxLatency());
            System.out.printf("  Last Committed Offset: %d%n", metrics.getLastCommittedOffset());

            totalMessages += metrics.getMessageCount();
            totalBytes += metrics.getTotalBytes();
        }

        System.out.printf("%nTotal Messages: %d%n", totalMessages);
        System.out.printf("Total Bytes: %d (%.2f MB)%n", totalBytes, totalBytes / 1024.0 / 1024.0);
        System.out.println("==============================================\n");
    }

    /**
     * 分区指标
     */
    private static class PartitionMetrics {
        private final AtomicLong messageCount = new AtomicLong(0);
        private final AtomicLong totalBytes = new AtomicLong(0);
        private final AtomicLong totalLatency = new AtomicLong(0);
        private final AtomicLong maxLatency = new AtomicLong(0);
        private volatile long lastCommittedOffset = -1;

        public void incrementMessageCount() {
            messageCount.incrementAndGet();
        }

        public void addMessageSize(int size) {
            totalBytes.addAndGet(size);
        }

        public void addLatency(long latencyMs) {
            totalLatency.addAndGet(latencyMs);
            // 更新最大延迟
            while (true) {
                long current = maxLatency.get();
                if (latencyMs <= current || maxLatency.compareAndSet(current, latencyMs)) {
                    break;
                }
            }
        }

        public void setLastCommittedOffset(long offset) {
            this.lastCommittedOffset = offset;
        }

        public long getMessageCount() {
            return messageCount.get();
        }

        public long getTotalBytes() {
            return totalBytes.get();
        }

        public double getAverageLatency() {
            long count = messageCount.get();
            return count > 0 ? (double) totalLatency.get() / count : 0;
        }

        public long getMaxLatency() {
            return maxLatency.get();
        }

        public long getLastCommittedOffset() {
            return lastCommittedOffset;
        }
    }
}
