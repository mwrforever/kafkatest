package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 延迟监控拦截器 - 记录消息发送延迟
 *
 * <p><strong>核心原理：</strong>
 * 在 onSend() 时记录发送时间戳，在 onAcknowledgement() 时计算延迟。
 * 统计各分区的发送延迟、成功率等指标。
 *
 * <p><strong>监控指标：</strong>
 * - 发送成功率
 * - 平均延迟
 * - 最大延迟
 * - 最小延迟
 * - 各分区发送量
 *
 * @author MQ Learning
 */
public class ProducerLatencyInterceptor implements ProducerInterceptor<String, String> {

    private final Map<Integer, AtomicLong> partitionSendTimes = new ConcurrentHashMap<>();
    private final AtomicLong totalSent = new AtomicLong(0);
    private final AtomicLong totalSuccess = new AtomicLong(0);
    private final AtomicLong totalFailed = new AtomicLong(0);
    private final AtomicLong totalLatencyNanos = new AtomicLong(0);
    private final AtomicLong maxLatencyNanos = new AtomicLong(0);
    private final AtomicLong minLatencyNanos = new AtomicLong(Long.MAX_VALUE);

    @Override
    public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
        // 记录发送时间（纳秒）
        partitionSendTimes.computeIfAbsent(
            record.partition() != null ? record.partition() : 0,
            k -> new AtomicLong()
        ).set(System.nanoTime());
        return record;
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        totalSent.incrementAndGet();

        if (exception != null) {
            totalFailed.incrementAndGet();
            System.err.printf("[LATENCY] Send failed: %s%n", exception.getMessage());
            return;
        }

        totalSuccess.incrementAndGet();

        // 计算延迟（毫秒）
        long sendTime = partitionSendTimes.getOrDefault(metadata.partition(), new AtomicLong()).get();
        long latencyNanos = System.nanoTime() - sendTime;
        double latencyMs = latencyNanos / 1_000_000.0;

        // 更新统计
        totalLatencyNanos.addAndGet(latencyNanos);

        // 更新最大延迟（使用 CAS 确保原子性）
        long currentMax = maxLatencyNanos.get();
        while (latencyNanos > currentMax) {
            if (maxLatencyNanos.compareAndSet(currentMax, latencyNanos)) {
                break;
            }
            currentMax = maxLatencyNanos.get();
        }

        // 更新最小延迟
        long currentMin = minLatencyNanos.get();
        while (latencyNanos < currentMin) {
            if (minLatencyNanos.compareAndSet(currentMin, latencyNanos)) {
                break;
            }
            currentMin = minLatencyNanos.get();
        }

        System.out.printf("[LATENCY] topic=%s, partition=%d, offset=%d, latency=%.2fms%n",
            metadata.topic(), metadata.partition(), metadata.offset(), latencyMs);
    }

    @Override
    public void close() {
        // 输出统计信息
        long sent = totalSent.get();
        long success = totalSuccess.get();
        long failed = totalFailed.get();
        double avgLatency = sent > 0 ? (totalLatencyNanos.get() / 1_000_000.0 / sent) : 0;
        double maxLatency = maxLatencyNanos.get() / 1_000_000.0;
        double minLatency = minLatencyNanos.get() == Long.MAX_VALUE ? 0 : minLatencyNanos.get() / 1_000_000.0;

        System.out.println("\n========== Producer Latency Stats ==========");
        System.out.printf("Total Sent: %d%n", sent);
        System.out.printf("Success: %d (%.2f%%)%n", success, 100.0 * success / sent);
        System.out.printf("Failed: %d (%.2f%%)%n", failed, 100.0 * failed / sent);
        System.out.printf("Avg Latency: %.2fms%n", avgLatency);
        System.out.printf("Max Latency: %.2fms%n", maxLatency);
        System.out.printf("Min Latency: %.2fms%n", minLatency);
        System.out.println("==========================================\n");
    }

    @Override
    public void configure(Map<String, ?> configs) {
    }
}