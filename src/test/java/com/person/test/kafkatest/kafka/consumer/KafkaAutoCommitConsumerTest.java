package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 自动提交消费者测试
 */
@EmbeddedKafka(partitions = 3, topics = {"test-auto-commit-topic"})
class KafkaAutoCommitConsumerTest {

    @Test
    void testAutoCommit(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-auto-commit-topic";
        String groupId = "auto-commit-group-" + System.currentTimeMillis();

        // Send test messages
        sendMessages(bootstrapServers, topic, 5);

        // Give producer time to send
        Thread.sleep(500);

        // Create auto commit consumer
        KafkaAutoCommitConsumer consumer = new KafkaAutoCommitConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        AtomicInteger processedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(5);

        // When
        Thread consumerThread = new Thread(() -> {
            consumer.consume(record -> {
                processedCount.incrementAndGet();
                latch.countDown();
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(5, processedCount.get());

        consumer.stop();
        consumerThread.join(2000);
        consumer.close();
    }

    @Test
    void testAutoCommitWithStats(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-auto-commit-topic";
        String groupId = "auto-commit-stats-group-" + System.currentTimeMillis();

        // Send test messages
        sendMessages(bootstrapServers, topic, 10);

        Thread.sleep(500);

        // Create auto commit consumer
        KafkaAutoCommitConsumer consumer = new KafkaAutoCommitConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        AtomicInteger processedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(10);

        // When
        Thread consumerThread = new Thread(() -> {
            KafkaAutoCommitConsumer.ConsumptionStats stats = consumer.consumeWithStats(record -> {
                processedCount.incrementAndGet();
                latch.countDown();
            });
            System.out.println("Final stats: " + stats);
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(10, processedCount.get());

        consumer.stop();
        consumerThread.join(2000);
        consumer.close();
    }

    @Test
    void testConsumeAndStop(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-auto-commit-topic";
        String groupId = "auto-commit-stop-group-" + System.currentTimeMillis();

        // Send test messages
        sendMessages(bootstrapServers, topic, 20);

        Thread.sleep(500);

        // Create auto commit consumer
        KafkaAutoCommitConsumer consumer = new KafkaAutoCommitConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        AtomicInteger processedCount = new AtomicInteger(0);

        // When - consume only 5 messages then stop
        Thread consumerThread = new Thread(() -> {
            int count = consumer.consumeAndStop(5, record -> {
                processedCount.incrementAndGet();
            });
            System.out.println("Consumed " + count + " messages");
        });
        consumerThread.start();

        // Then
        Thread.sleep(2000);
        assertTrue(processedCount.get() >= 5);

        consumer.close();
    }

    @Test
    void testPauseAndResume(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-auto-commit-topic";
        String groupId = "auto-commit-pause-group-" + System.currentTimeMillis();

        // Send test messages
        sendMessages(bootstrapServers, topic, 20);

        Thread.sleep(500);

        // Create auto commit consumer
        KafkaAutoCommitConsumer consumer = new KafkaAutoCommitConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        AtomicInteger processedCount = new AtomicInteger(0);
        CountDownLatch firstBatchLatch = new CountDownLatch(3);

        // When - consume first 3 messages
        Thread consumerThread = new Thread(() -> {
            consumer.consume(record -> {
                processedCount.incrementAndGet();
                firstBatchLatch.countDown();

                // Pause after 3 messages
                if (processedCount.get() == 3) {
                    consumer.pause();
                    System.out.println("Paused after 3 messages");
                }
            });
        });
        consumerThread.start();

        // Then
        assertTrue(firstBatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(3, processedCount.get());

        // Wait to ensure no more messages are processed while paused
        Thread.sleep(500);
        assertEquals(3, processedCount.get());

        // Resume
        consumer.resume();
        System.out.println("Resumed");

        // Give some time to process more
        Thread.sleep(1000);

        consumer.stop();
        consumerThread.join(2000);
        consumer.close();
    }

    private void sendMessages(String bootstrapServers, String topic, int count) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        for (int i = 0; i < count; i++) {
            producer.send(new org.apache.kafka.clients.producer.ProducerRecord<>(
                topic, "key-" + i, "value-" + i
            ));
        }

        producer.flush();
        producer.close();
    }
}
