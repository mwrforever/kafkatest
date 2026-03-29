package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaConsumer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;

import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 自定义分区策略测试
 *
 * <p><strong>测试策略：</strong>
 * 1. 测试轮询分区器：消息应均匀分布到各分区
 * 2. 测试哈希分区器：相同内容的消息应在同一分区
 * 3. 验证分区分配的正确性
 */
@EmbeddedKafka(partitions = 3, topics = {"test-partitioner-topic"})
class KafkaCustomPartitionerProducerTest {

    @Test
    void testRoundRobinPartitioner(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        CustomPartitionerProducer producer = CustomPartitionerProducer.withRoundRobin(
            embeddedKafkaBroker.getBrokersAsString()
        );
        String topic = "test-partitioner-topic";
        int messageCount = 9;

        // Create consumer
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "test-roundrobin-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(topic));
        ContainerTestUtils.waitForAssignment(consumer, 3);

        Map<Integer, AtomicInteger> partitionCounts = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            partitionCounts.put(i, new AtomicInteger(0));
        }
        CountDownLatch latch = new CountDownLatch(messageCount);

        new Thread(() -> {
            while (latch.getCount() > 0) {
                var records = consumer.poll(java.time.Duration.ofMillis(100));
                for (var record : records) {
                    partitionCounts.get(record.partition()).incrementAndGet();
                    latch.countDown();
                }
            }
        }).start();

        // When - send 9 messages, they should be distributed roughly evenly
        for (int i = 0; i < messageCount; i++) {
            producer.send(topic, "key-" + i, "value-" + i);
        }

        // Then
        assertTrue(latch.await(5, TimeUnit.SECONDS));

        // Verify distribution - each partition should have roughly 3 messages (9/3)
        for (int i = 0; i < 3; i++) {
            int count = partitionCounts.get(i).get();
            System.out.printf("Partition %d: %d messages%n", i, count);
            assertTrue(count >= 2 && count <= 4,
                "Partition " + i + " has " + count + " messages, expected around 3");
        }

        producer.close();
        consumer.close();
    }

    @Test
    void testHashPartitioner(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        CustomPartitionerProducer producer = CustomPartitionerProducer.withHash(
            embeddedKafkaBroker.getBrokersAsString()
        );
        String topic = "test-partitioner-topic";

        // Create consumer
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "test-hash-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(topic));
        ContainerTestUtils.waitForAssignment(consumer, 3);

        Map<Integer, List<String>> partitionMessages = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            partitionMessages.put(i, new ArrayList<>());
        }
        CountDownLatch latch = new CountDownLatch(3);

        new Thread(() -> {
            while (latch.getCount() > 0) {
                var records = consumer.poll(java.time.Duration.ofMillis(100));
                for (var record : records) {
                    partitionMessages.get(record.partition()).add(record.value());
                    latch.countDown();
                }
            }
        }).start();

        // When - send 3 messages with same content, they should go to same partition
        producer.send(topic, "key", "same-content");
        producer.send(topic, "key2", "same-content");
        producer.send(topic, "key3", "same-content");

        // Then
        assertTrue(latch.await(5, TimeUnit.SECONDS));

        // Find which partition received the messages
        int nonEmptyPartitionCount = 0;
        for (int i = 0; i < 3; i++) {
            if (!partitionMessages.get(i).isEmpty()) {
                nonEmptyPartitionCount++;
            }
        }

        // All messages with same content should be in one partition
        assertEquals(1, nonEmptyPartitionCount,
            "Same content messages should go to same partition");

        producer.close();
        consumer.close();
    }

    @Test
    void testDefaultPartitioner(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        CustomPartitionerProducer producer = CustomPartitionerProducer.withDefault(
            embeddedKafkaBroker.getBrokersAsString()
        );
        String topic = "test-partitioner-topic";

        // When - same key should go to same partition
        var result1 = producer.send(topic, "same-key", "value1");
        var result2 = producer.send(topic, "same-key", "value2");
        var result3 = producer.send(topic, "same-key", "value3");

        // Then
        assertEquals(result1.getRecordMetadata().partition(),
            result2.getRecordMetadata().partition());
        assertEquals(result2.getRecordMetadata().partition(),
            result3.getRecordMetadata().partition());

        producer.close();
    }
}
