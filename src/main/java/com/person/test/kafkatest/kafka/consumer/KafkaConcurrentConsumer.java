package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * Kafka 并发消息消费者
 *
 * <p><strong>核心原理：</strong>
 * Kafka 通过分区实现并发消费。每个分区只能被同一消费者组内的一个消费者实例消费。
 * 通过增加消费者实例数（不超过分区数），可以实现并行消费。
 *
 * <p><strong>并发模型：</strong>
 * - 分区是并行度的最小单位
 * - N 个分区可支持 N 个消费者并发
 * - 消费者数 > 分区数时，多余消费者空闲
 * - 消费者数 < 分区数时，部分分区被并发处理
 *
 * <p><strong>消费者数量与分区数关系：</strong>
 *
 * | 分区数 | 消费者数 | 并发度 |
 * |-------|---------|-------|
 * | 3     | 1       | 1     |
 * | 3     | 3       | 3     |
 * | 3     | 6       | 3 (3个空闲) |
 * | 3     | 2       | 2 (1个处理2个分区) |
 *
 * <p><strong>多线程消费模式：</strong>
 * 1. 消费者池模式：维护多个消费者实例
 * 2. 线程池模式：单消费者 + 线程池处理
 * 3. 分区分配模式：按分区分配处理线程
 *
 * <p><strong>生产环境调优：</strong>
 * - 设置合理的分区数（考虑吞吐量需求）
 * - 设置合适的 concurrency（每个消费者实例的线程数）
 * - 合理配置 max.poll.records（每次拉取的消息数）
 * - 监控 Rebalance 发生频率
 *
 * <p><strong>并发消费的问题：</strong>
 * 1. 消息乱序：不同分区消息可并发处理
 * 2. 负载不均：分区分配可能不均匀
 * 3. Rebalance 复杂：多线程时 Rebalance 处理更复杂
 *
 * @author MQ Learning
 */
public class KafkaConcurrentConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final String groupId;
    private final ExecutorService executorService;
    private final int concurrency;

    /**
     * 创建并发消费者
     *
     * @param bootstrapServers Kafka 地址
     * @param groupId         消费者组 ID
     * @param concurrency     并发处理线程数
     */
    public KafkaConcurrentConsumer(String bootstrapServers, String groupId, int concurrency) {
        this.groupId = groupId;
        this.concurrency = concurrency;
        this.executorService = Executors.newFixedThreadPool(concurrency);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());
        // 适当增加每次拉取的数量
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        this.consumer = new KafkaConsumer<>(props);
    }

    /**
     * 订阅主题
     */
    public void subscribe(Collection<String> topics) {
        consumer.subscribe(topics);
    }

    /**
     * 并发消费消息
     *
     * <p>使用线程池并发处理消息
     *
     * @param processor 消息处理函数
     */
    public void consumeConcurrent(Consumer<ConsumerRecord<String, String>> processor) {
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                // 按分区分组，每个分区的消息提交到线程池
                Map<TopicPartition, List<ConsumerRecord<String, String>>> recordsByPartition =
                    new java.util.HashMap<>();
                for (ConsumerRecord<String, String> record : records) {
                    TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                    recordsByPartition.computeIfAbsent(tp, k -> new java.util.ArrayList<>()).add(record);
                }

                // 为每个分区创建一个处理任务
                List<Future<?>> futures = new ArrayList<>();
                for (Map.Entry<TopicPartition, List<ConsumerRecord<String, String>>> entry :
                     recordsByPartition.entrySet()) {
                    Future<?> future = executorService.submit(() -> {
                        for (ConsumerRecord<String, String> record : entry.getValue()) {
                            processor.accept(record);
                        }
                    });
                    futures.add(future);
                }

                // 等待所有任务完成
                for (Future<?> future : futures) {
                    try {
                        future.get();
                    } catch (Exception e) {
                        System.err.println("Error processing records: " + e.getMessage());
                    }
                }
            }
        } finally {
            shutdown();
        }
    }

    /**
     * 并发消费，带负载均衡统计
     *
     * @param processor 消息处理函数
     * @return 负载统计
     */
    public LoadBalancerStats consumeWithLoadBalancing(
            Consumer<ConsumerRecord<String, String>> processor) {
        LoadBalancerStats stats = new LoadBalancerStats(concurrency);

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                // 按分区并发处理
                Map<TopicPartition, List<ConsumerRecord<String, String>>> recordsByPartition =
                    new java.util.HashMap<>();
                for (ConsumerRecord<String, String> record : records) {
                    TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                    recordsByPartition.computeIfAbsent(tp, k -> new java.util.ArrayList<>()).add(record);
                }

                CountDownLatch latch = new CountDownLatch(recordsByPartition.size());

                for (Map.Entry<TopicPartition, List<ConsumerRecord<String, String>>> entry :
                     recordsByPartition.entrySet()) {
                    executorService.submit(() -> {
                        try {
                            int threadId = (int) (Thread.currentThread().getId() % concurrency);
                            for (ConsumerRecord<String, String> record : entry.getValue()) {
                                processor.accept(record);
                                stats.recordMessage(threadId);
                            }
                        } finally {
                            latch.countDown();
                        }
                    });
                }

                latch.await();
            }
        } catch (Exception e) {
            System.err.println("Error in consumer: " + e.getMessage());
        } finally {
            shutdown();
        }

        return stats;
    }

    /**
     * 并发消费，带限流控制
     *
     * @param processor    消息处理函数
     * @param maxPerSecond 每秒最大处理消息数
     */
    public void consumeWithRateLimiting(Consumer<ConsumerRecord<String, String>> processor,
                                         int maxPerSecond) {
        RateLimiter rateLimiter = new RateLimiter(maxPerSecond);

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty()) {
                    continue;
                }

                CountDownLatch latch = new CountDownLatch(records.count());

                for (ConsumerRecord<String, String> record : records) {
                    executorService.submit(() -> {
                        rateLimiter.acquire();
                        processor.accept(record);
                        latch.countDown();
                    });
                }

                latch.await();
            }
        } catch (Exception e) {
            System.err.println("Error in consumer: " + e.getMessage());
        } finally {
            shutdown();
        }
    }

    /**
     * 关闭消费者
     */
    public void shutdown() {
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(10, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            executorService.shutdownNow();
        }
        try {
            consumer.close();
        } catch (Exception e) {
            System.err.println("Error closing consumer: " + e.getMessage());
        }
    }

    /**
     * 负载均衡统计
     */
    public static class LoadBalancerStats {
        private final int threadCount;
        private final AtomicInteger[] threadCounts;
        private final long startTime;

        public LoadBalancerStats(int threadCount) {
            this.threadCount = threadCount;
            this.threadCounts = new AtomicInteger[threadCount];
            for (int i = 0; i < threadCount; i++) {
                threadCounts[i] = new AtomicInteger(0);
            }
            this.startTime = System.currentTimeMillis();
        }

        public void recordMessage(int threadId) {
            if (threadId >= 0 && threadId < threadCount) {
                threadCounts[threadId].incrementAndGet();
            }
        }

        public int getThreadCount(int threadId) {
            if (threadId >= 0 && threadId < threadCount) {
                return threadCounts[threadId].get();
            }
            return 0;
        }

        public int getTotalCount() {
            int total = 0;
            for (int i = 0; i < threadCount; i++) {
                total += threadCounts[i].get();
            }
            return total;
        }

        public double getAveragePerThread() {
            return (double) getTotalCount() / threadCount;
        }

        public long getElapsedTime() {
            return System.currentTimeMillis() - startTime;
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append("LoadBalancerStats{total=").append(getTotalCount())
                .append(", elapsed=").append(getElapsedTime()).append("ms, threads=[");
            for (int i = 0; i < threadCount; i++) {
                if (i > 0) sb.append(", ");
                sb.append("t").append(i).append("=").append(threadCounts[i].get());
            }
            sb.append("]}");
            return sb.toString();
        }
    }

    /**
     * 简单限流器
     */
    public static class RateLimiter {
        private final int permitsPerSecond;
        private final long intervalNanos;
        private long nextPermitTime = 0;

        public RateLimiter(int permitsPerSecond) {
            this.permitsPerSecond = permitsPerSecond;
            this.intervalNanos = 1_000_000_000L / permitsPerSecond;
        }

        public synchronized void acquire() {
            long now = System.nanoTime();
            if (nextPermitTime == 0) {
                nextPermitTime = now;
            }

            while (now < nextPermitTime) {
                long sleepTime = (nextPermitTime - now) / 1_000_000; // 转换为毫秒
                if (sleepTime > 0) {
                    try {
                        Thread.sleep(sleepTime);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
                now = System.nanoTime();
            }
            nextPermitTime = now + intervalNanos;
        }
    }
}