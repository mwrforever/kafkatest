package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 并发消费者测试
 */
@EmbeddedKafka(partitions = 3, topics = {"test-concurrent-topic"})
class KafkaConcurrentConsumerTest {

    @Test
    void testConcurrentConsumption(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-concurrent-topic";
        String groupId = "concurrent-group-" + System.currentTimeMillis();
        int concurrency = 3;

        // Send test messages
        sendMessages(bootstrapServers, topic, 30);

        Thread.sleep(500);

        // Create concurrent consumer
        KafkaConcurrentConsumer consumer = new KafkaConcurrentConsumer(
            bootstrapServers, groupId, concurrency
        );
        consumer.subscribe(Collections.singletonList(topic));

        AtomicInteger processedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(30);

        // When
        Thread consumerThread = new Thread(() -> {
            consumer.consumeConcurrent(record -> {
                processedCount.incrementAndGet();
                latch.countDown();
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(30, TimeUnit.SECONDS));
        assertEquals(30, processedCount.get());

        consumer.shutdown();
        consumerThread.join(2000);
    }

    @Test
    void testConcurrentWithLoadBalancing(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-concurrent-topic";
        String groupId = "load-balance-group-" + System.currentTimeMillis();
        int concurrency = 3;

        // Send test messages
        sendMessages(bootstrapServers, topic, 30);

        Thread.sleep(500);

        // Create concurrent consumer
        KafkaConcurrentConsumer consumer = new KafkaConcurrentConsumer(
            bootstrapServers, groupId, concurrency
        );
        consumer.subscribe(Collections.singletonList(topic));

        AtomicInteger processedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(30);

        // When
        Thread consumerThread = new Thread(() -> {
            KafkaConcurrentConsumer.LoadBalancerStats stats = consumer.consumeWithLoadBalancing(record -> {
                processedCount.incrementAndGet();
                latch.countDown();
            });
            System.out.println("Load stats: " + stats);
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(30, TimeUnit.SECONDS));
        assertEquals(30, processedCount.get());

        consumer.shutdown();
        consumerThread.join(2000);
    }

    @Test
    void testConcurrentWithRateLimiting(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-concurrent-topic";
        String groupId = "rate-limit-group-" + System.currentTimeMillis();
        int concurrency = 2;
        int rateLimit = 10; // 10 messages per second

        // Send test messages
        sendMessages(bootstrapServers, topic, 20);

        Thread.sleep(500);

        // Create concurrent consumer with rate limiting
        KafkaConcurrentConsumer consumer = new KafkaConcurrentConsumer(
            bootstrapServers, groupId, concurrency
        );
        consumer.subscribe(Collections.singletonList(topic));

        AtomicInteger processedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(20);
        long startTime = System.currentTimeMillis();

        // When
        Thread consumerThread = new Thread(() -> {
            consumer.consumeWithRateLimiting(record -> {
                processedCount.incrementAndGet();
                latch.countDown();
            }, rateLimit);
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(30, TimeUnit.SECONDS));
        long elapsed = System.currentTimeMillis() - startTime;

        assertEquals(20, processedCount.get());
        // Should take at least 2 seconds (20 messages / 10 per second)
        assertTrue(elapsed >= 2000, "Rate limiting should slow down processing");
        System.out.println("Processed 20 messages in " + elapsed + "ms with rate limit " + rateLimit);

        consumer.shutdown();
        consumerThread.join(2000);
    }

    @Test
    void testMultiplePartitionsDistribution(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-concurrent-topic";
        String groupId = "partition-distribution-" + System.currentTimeMillis();
        int concurrency = 3;

        // Send more messages to see distribution
        sendMessages(bootstrapServers, topic, 60);

        Thread.sleep(500);

        // Create concurrent consumer
        KafkaConcurrentConsumer consumer = new KafkaConcurrentConsumer(
            bootstrapServers, groupId, concurrency
        );
        consumer.subscribe(Collections.singletonList(topic));

        Map<Integer, AtomicInteger> partitionCounts = new ConcurrentHashMap<>();
        for (int i = 0; i < 3; i++) {
            partitionCounts.put(i, new AtomicInteger(0));
        }
        CountDownLatch latch = new CountDownLatch(60);

        // When
        Thread consumerThread = new Thread(() -> {
            consumer.consumeConcurrent(record -> {
                partitionCounts.get(record.partition()).incrementAndGet();
                latch.countDown();
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(30, TimeUnit.SECONDS));

        // Print distribution
        System.out.println("Partition distribution:");
        for (int i = 0; i < 3; i++) {
            System.out.printf("  Partition %d: %d messages%n",
                i, partitionCounts.get(i).get());
        }

        consumer.shutdown();
        consumerThread.join(2000);
    }

    private void sendMessages(String bootstrapServers, String topic, int count) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        for (int i = 0; i < count; i++) {
            producer.send(new ProducerRecord<>(topic, "key-" + i, "value-" + i));
        }

        producer.flush();
        producer.close();
    }
}