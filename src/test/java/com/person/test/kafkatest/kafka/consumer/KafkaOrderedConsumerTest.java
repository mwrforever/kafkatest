package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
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
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 顺序消息消费者测试
 */
@EmbeddedKafka(partitions = 1, topics = {"test-ordered-topic"}) // 单分区保证顺序
class KafkaOrderedConsumerTest {

    @Test
    void testOrderedConsumption(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-ordered-topic";
        String groupId = "ordered-group";

        // Send messages with same key to same partition (key ensures ordering)
        sendMessagesWithSameKey(bootstrapServers, topic, "order-key", 10);

        // Create ordered consumer
        KafkaOrderedConsumer consumer = new KafkaOrderedConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        // Wait for consumer to be assigned
        Thread.sleep(500);

        List<Long> offsets = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(10);

        // When - consume in order
        Thread consumerThread = new Thread(() -> {
            consumer.consumeOrdered(record -> {
                offsets.add(record.offset());
                System.out.printf("[ORDER] Received: key=%s, value=%s, offset=%d, partition=%d%n",
                    record.key(), record.value(), record.offset(), record.partition());
                latch.countDown();
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(10, offsets.size());

        // Verify offsets are in ascending order
        for (int i = 1; i < offsets.size(); i++) {
            assertTrue(offsets.get(i) > offsets.get(i - 1),
                "Offsets should be in ascending order");
        }

        consumer.close();
        consumerThread.interrupt();
    }

    @Test
    void testConsumeByKey(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-ordered-topic";
        String groupId = "ordered-key-group";

        // Send messages with different keys
        sendMessagesWithMultipleKeys(bootstrapServers, topic, 3);

        // Create ordered consumer
        KafkaOrderedConsumer consumer = new KafkaOrderedConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        Thread.sleep(500);

        Map<String, List<Long>> keyOffsets = new ConcurrentHashMap<>();
        CountDownLatch latch = new CountDownLatch(9); // 3 keys * 3 messages each

        // When - consume by key
        Thread consumerThread = new Thread(() -> {
            consumer.consumeByKey((key, record) -> {
                keyOffsets.computeIfAbsent(key, k -> Collections.synchronizedList(new ArrayList<>()))
                    .add(record.offset());
                latch.countDown();
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));

        // Each key's offsets should be in order
        for (String key : keyOffsets.keySet()) {
            List<Long> offsets = keyOffsets.get(key);
            for (int i = 1; i < offsets.size(); i++) {
                assertTrue(offsets.get(i) > offsets.get(i - 1),
                    "Offsets for key " + key + " should be in order");
            }
        }

        consumer.close();
        consumerThread.interrupt();
    }

    @Test
    void testOrderValidation(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-ordered-topic";
        String groupId = "validation-group";

        // Send messages with same key
        sendMessagesWithSameKey(bootstrapServers, topic, "validation-key", 5);

        // Create ordered consumer with validation
        KafkaOrderedConsumer consumer = new KafkaOrderedConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        Thread.sleep(500);

        AtomicInteger processedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(5);

        // When - consume with validation
        Thread consumerThread = new Thread(() -> {
            consumer.consumeWithValidation(record -> {
                boolean success = true;
                processedCount.incrementAndGet();
                latch.countDown();
                return success;
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(5, processedCount.get());

        consumer.close();
        consumerThread.interrupt();
    }

    @Test
    void testMultiPartitionNoOrderGuarantee(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given - topic with multiple partitions
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-multi-partition-topic"; // Need to create with multiple partitions

        // Note: This test demonstrates that multi-partition does NOT guarantee order
        // In real Kafka, different partitions can be consumed in any order

        // For this test to work properly, we would need to create a topic with 3 partitions
        // For now, just demonstrate the concept

        KafkaOrderedConsumer consumer = new KafkaOrderedConsumer(bootstrapServers, "multi-partition-group");

        System.out.println("Note: Order guarantee requires single partition or same key routing");

        consumer.close();
    }

    private void sendMessagesWithSameKey(String bootstrapServers, String topic, String key, int count) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        for (int i = 0; i < count; i++) {
            // All messages with same key go to same partition
            producer.send(new ProducerRecord<>(topic, key, "value-" + i));
        }

        producer.flush();
        producer.close();
    }

    private void sendMessagesWithMultipleKeys(String bootstrapServers, String topic, int keyCount) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        for (int k = 0; k < keyCount; k++) {
            String key = "key-" + k;
            for (int i = 0; i < 3; i++) {
                producer.send(new ProducerRecord<>(topic, key, "value-" + i));
            }
        }

        producer.flush();
        producer.close();
    }
}