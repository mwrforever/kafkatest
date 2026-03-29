package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 手动提交消费者测试
 */
@EmbeddedKafka(partitions = 3, topics = {"test-manual-commit-topic"})
class KafkaManualCommitConsumerTest {

    @Test
    void testSyncCommit(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-manual-commit-topic";
        String groupId = "manual-sync-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 6);

        // Create manual commit consumer
        KafkaManualCommitConsumer consumer = new KafkaManualCommitConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        // Give producer time to send
        Thread.sleep(500);

        AtomicInteger processedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(6);

        // When - consume with sync commit
        Thread consumerThread = new Thread(() -> {
            consumer.consumeAndSyncCommit(10, record -> {
                processedCount.incrementAndGet();
                latch.countDown();
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(6, processedCount.get());

        consumerThread.interrupt();
        consumer.close();
    }

    @Test
    void testAsyncCommit(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-manual-commit-topic";
        String groupId = "manual-async-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 3);

        // Create manual commit consumer
        KafkaManualCommitConsumer consumer = new KafkaManualCommitConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        Thread.sleep(500);

        AtomicInteger processedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(3);

        // When - consume with async commit
        Thread consumerThread = new Thread(() -> {
            consumer.consumeAndAsyncCommit(record -> {
                processedCount.incrementAndGet();
                latch.countDown();
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(3, processedCount.get());

        consumerThread.interrupt();
        consumer.close();
    }

    @Test
    void testCommitByPartition(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-manual-commit-topic";
        String groupId = "manual-partition-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 9);

        // Create manual commit consumer
        KafkaManualCommitConsumer consumer = new KafkaManualCommitConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        Thread.sleep(500);

        Map<Integer, AtomicInteger> partitionCounts = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            partitionCounts.put(i, new AtomicInteger(0));
        }
        CountDownLatch latch = new CountDownLatch(9);

        // When - consume by partition
        Thread consumerThread = new Thread(() -> {
            consumer.consumeByPartition((partition, records) -> {
                for (ConsumerRecord<String, String> record : records) {
                    partitionCounts.get(record.partition()).incrementAndGet();
                    latch.countDown();
                }
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));

        int total = 0;
        for (int i = 0; i < 3; i++) {
            int count = partitionCounts.get(i).get();
            System.out.printf("Partition %d: %d messages%n", i, count);
            total += count;
        }
        assertEquals(9, total);

        consumerThread.interrupt();
        consumer.close();
    }

    @Test
    void testBatchCommit(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-manual-commit-topic";
        String groupId = "manual-batch-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 10);

        // Create manual commit consumer
        KafkaManualCommitConsumer consumer = new KafkaManualCommitConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        Thread.sleep(500);

        List<List<ConsumerRecord<String, String>>> batches = Collections.synchronizedList(
            new ArrayList<>()
        );
        CountDownLatch latch = new CountDownLatch(10);

        // When - consume in batches
        Thread consumerThread = new Thread(() -> {
            consumer.consumeBatch(3, batch -> {
                batches.add(batch);
                batch.forEach(r -> latch.countDown());
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));

        System.out.println("Received " + batches.size() + " batches");
        int total = batches.stream().mapToInt(List::size).sum();
        assertEquals(10, total);

        consumerThread.interrupt();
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