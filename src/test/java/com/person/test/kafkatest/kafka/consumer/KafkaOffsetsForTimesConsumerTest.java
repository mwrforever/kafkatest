package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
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
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 时间戳查询测试
 */
@EmbeddedKafka(partitions = 3, topics = {"test-time-topic"})
class KafkaOffsetsForTimesConsumerTest {

    @Test
    void testFindOffsetsForTime(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-time-topic";
        String groupId = "time-search-group";

        // Send messages
        sendMessages(bootstrapServers, topic, 20);

        Thread.sleep(500);

        // Create consumer
        KafkaOffsetsForTimesConsumer consumer = new KafkaOffsetsForTimesConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // When - get current timestamp
        long now = System.currentTimeMillis();

        // Query offsets for a recent timestamp
        Map<TopicPartition, OffsetAndTimestamp> offsets = consumer.findOffsetsForTime(now);

        // Then
        assertNotNull(offsets);
        assertEquals(3, offsets.size()); // 3 partitions

        for (Map.Entry<TopicPartition, OffsetAndTimestamp> entry : offsets.entrySet()) {
            System.out.printf("Partition %d: offset=%d, timestamp=%d%n",
                entry.getKey().partition(),
                entry.getValue() != null ? entry.getValue().offset() : "null",
                entry.getValue() != null ? entry.getValue().timestamp() : "null");
        }

        consumer.close();
    }

    @Test
    void testFindOffsetsForTimeString(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-time-topic";
        String groupId = "time-string-group";

        // Send messages
        sendMessages(bootstrapServers, topic, 10);

        Thread.sleep(500);

        // Create consumer
        KafkaOffsetsForTimesConsumer consumer = new KafkaOffsetsForTimesConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // When - query using time string
        String timeStr = LocalDateTime.now()
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));

        Map<TopicPartition, OffsetAndTimestamp> offsets = consumer.findOffsetsForTimeString(timeStr);

        // Then
        assertNotNull(offsets);
        assertEquals(3, offsets.size());

        consumer.close();
    }

    @Test
    void testConsumeFromTime(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-time-topic";
        String groupId = "consume-time-group";

        // Record send time
        long sendTime = System.currentTimeMillis();
        sendMessages(bootstrapServers, topic, 10);
        Thread.sleep(500);

        // Create consumer
        KafkaOffsetsForTimesConsumer consumer = new KafkaOffsetsForTimesConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // When - consume from send time
        AtomicInteger consumedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(10);

        Thread consumeThread = new Thread(() -> {
            consumer.consumeFromTime(sendTime - 1000, record -> {
                consumedCount.incrementAndGet();
                latch.countDown();
            });
        });
        consumeThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(10, consumedCount.get());

        consumeThread.interrupt();
        consumer.close();
    }

    @Test
    void testConsumeInTimeRange(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-time-topic";
        String groupId = "time-range-group";

        // Send messages with timestamp
        long startTime = System.currentTimeMillis();
        sendMessages(bootstrapServers, topic, 10);
        long endTime = System.currentTimeMillis();

        Thread.sleep(500);

        // Create consumer
        KafkaOffsetsForTimesConsumer consumer = new KafkaOffsetsForTimesConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // When
        AtomicInteger consumedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(10);

        Thread rangeThread = new Thread(() -> {
            consumer.consumeInTimeRange(startTime - 1000, endTime + 1000, record -> {
                consumedCount.incrementAndGet();
                latch.countDown();
            });
        });
        rangeThread.start();

        // Then
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(10, consumedCount.get());

        rangeThread.interrupt();
        consumer.close();
    }

    @Test
    void testGetPartitionTimeRanges(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-time-topic";
        String groupId = "time-range-info-group";

        sendMessages(bootstrapServers, topic, 15);

        Thread.sleep(500);

        // Create consumer
        KafkaOffsetsForTimesConsumer consumer = new KafkaOffsetsForTimesConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // When
        Map<TopicPartition, KafkaOffsetsForTimesConsumer.TimeRange> timeRanges =
            consumer.getPartitionTimeRanges();

        // Then
        assertNotNull(timeRanges);
        assertEquals(3, timeRanges.size());

        for (Map.Entry<TopicPartition, KafkaOffsetsForTimesConsumer.TimeRange> entry :
             timeRanges.entrySet()) {
            System.out.printf("Partition %d: %s%n",
                entry.getKey().partition(), entry.getValue());
        }

        consumer.close();
    }

    @Test
    void testFindEarliestRetainedOffsets(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-time-topic";
        String groupId = "earliest-offset-group";

        sendMessages(bootstrapServers, topic, 5);

        Thread.sleep(500);

        // Create consumer
        KafkaOffsetsForTimesConsumer consumer = new KafkaOffsetsForTimesConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // When
        Map<TopicPartition, Long> earliestOffsets = consumer.findEarliestRetainedOffsets();

        // Then
        assertNotNull(earliestOffsets);
        assertEquals(3, earliestOffsets.size());

        for (Map.Entry<TopicPartition, Long> entry : earliestOffsets.entrySet()) {
            assertEquals((Long) 0L, entry.getValue(),
                "Earliest offset should be 0 for new partition");
        }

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
            producer.send(new ProducerRecord<>(topic, "key-" + i, "value-" + i));
        }

        producer.flush();
        producer.close();
    }
}
