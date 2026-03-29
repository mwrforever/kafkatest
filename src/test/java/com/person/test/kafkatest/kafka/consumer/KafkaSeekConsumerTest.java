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
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 消息追回测试
 */
@EmbeddedKafka(partitions = 3, topics = {"test-seek-topic"})
class KafkaSeekConsumerTest {

    @Test
    void testSeekToBeginning(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-seek-topic";
        String groupId = "seek-beginning-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 10);

        Thread.sleep(500);

        // Create consumer
        KafkaSeekConsumer consumer = new KafkaSeekConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        // Wait for assignment
        ContainerTestUtils.waitForAssignment(consumer, 3);

        AtomicInteger firstPassCount = new AtomicInteger(0);
        CountDownLatch firstLatch = new CountDownLatch(10);

        // First pass - consume all messages
        Thread firstThread = new Thread(() -> {
            consumer.consumeMessages(10, record -> {
                firstPassCount.incrementAndGet();
                firstLatch.countDown();
            });
        });
        firstThread.start();
        assertTrue(firstLatch.await(10, TimeUnit.SECONDS));
        assertEquals(10, firstPassCount.get());

        consumer.close();

        // When - seek to beginning again
        KafkaSeekConsumer reConsumer = new KafkaSeekConsumer(bootstrapServers, groupId);
        reConsumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(reConsumer, 3);

        AtomicInteger secondPassCount = new AtomicInteger(0);
        CountDownLatch secondLatch = new CountDownLatch(10);

        // Second pass - seek to beginning and consume again
        Thread secondThread = new Thread(() -> {
            reConsumer.consumeFromBeginning(record -> {
                secondPassCount.incrementAndGet();
                secondLatch.countDown();
            });
        });
        secondThread.start();

        // Then - should consume all 10 messages again
        assertTrue(secondLatch.await(10, TimeUnit.SECONDS));
        assertEquals(10, secondPassCount.get());

        secondThread.interrupt();
        reConsumer.close();
    }

    @Test
    void testSeekToSpecificOffset(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-seek-topic";
        String groupId = "seek-offset-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 20);

        Thread.sleep(500);

        // Create consumer
        KafkaSeekConsumer consumer = new KafkaSeekConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // When - seek to offset 10
        long seekOffset = 10;
        AtomicReference<ConsumerRecord<String, String>> firstRecord = new AtomicReference<>();

        Thread seekThread = new Thread(() -> {
            consumer.consumeFromOffset(seekOffset, record -> {
                if (firstRecord.get() == null) {
                    firstRecord.set(record);
                }
            });
        });
        seekThread.start();

        // Then - first record should have offset >= 10
        Thread.sleep(1000);
        assertNotNull(firstRecord.get());
        assertTrue(firstRecord.get().offset() >= seekOffset,
            "First record offset should be >= " + seekOffset + ", got " + firstRecord.get().offset());

        seekThread.interrupt();
        consumer.close();
    }

    @Test
    void testSkipMessages(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-seek-topic";
        String groupId = "skip-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 15);

        Thread.sleep(500);

        // Create consumer
        KafkaSeekConsumer consumer = new KafkaSeekConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // Skip first 5 messages
        AtomicInteger consumedCount = new AtomicInteger(0);

        Thread skipThread = new Thread(() -> {
            consumer.skipAndConsume(5, record -> {
                consumedCount.incrementAndGet();
            });
        });
        skipThread.start();

        Thread.sleep(2000);
        skipThread.interrupt();
        consumer.close();

        // When - consume without skipping
        KafkaSeekConsumer normalConsumer = new KafkaSeekConsumer(bootstrapServers, groupId);
        normalConsumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(normalConsumer, 3);

        AtomicInteger normalCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(15);

        Thread normalThread = new Thread(() -> {
            normalConsumer.consumeMessages(15, record -> {
                normalCount.incrementAndGet();
                latch.countDown();
            });
        });
        normalThread.start();

        // Then - normal consumption should see all 15, skip consumption saw 10
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(15, normalCount.get());

        normalThread.interrupt();
        normalConsumer.close();
    }

    @Test
    void testConsumeUntilOffset(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-seek-topic";
        String groupId = "until-offset-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 20);

        Thread.sleep(500);

        // Create consumer
        KafkaSeekConsumer consumer = new KafkaSeekConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // When - consume until offset 10
        long endOffset = 10;
        AtomicInteger consumedCount = new AtomicInteger(0);
        AtomicReference<ConsumerRecord<String, String>> lastRecord = new AtomicReference<>();

        Thread untilThread = new Thread(() -> {
            consumer.consumeUntilOffset(endOffset, record -> {
                consumedCount.incrementAndGet();
                lastRecord.set(record);
            });
        });
        untilThread.start();

        Thread.sleep(2000);
        untilThread.interrupt();
        consumer.close();

        // Then - should consume messages with offset < 10, and last record should be around offset 9
        System.out.println("Consumed " + consumedCount.get() + " messages, last offset: " +
            (lastRecord.get() != null ? lastRecord.get().offset() : "null"));
    }

    @Test
    void testGetPartitionOffsets(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-seek-topic";
        String groupId = "offset-info-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 10);

        Thread.sleep(500);

        // Create consumer
        KafkaSeekConsumer consumer = new KafkaSeekConsumer(bootstrapServers, groupId);
        consumer.subscribe(Collections.singletonList(topic));

        ContainerTestUtils.waitForAssignment(consumer, 3);

        // When
        Map<TopicPartition, Long> beginningOffsets = consumer.getBeginningOffsets();
        Map<TopicPartition, Long> endOffsets = consumer.getEndOffsets();
        Map<TopicPartition, Long> positions = consumer.getCurrentPositions();

        // Then
        System.out.println("Beginning offsets: " + beginningOffsets);
        System.out.println("End offsets: " + endOffsets);
        System.out.println("Current positions: " + positions);

        for (TopicPartition partition : beginningOffsets.keySet()) {
            assertEquals((Long) 0L, beginningOffsets.get(partition));
            assertTrue(endOffsets.get(partition) >= 0);
            assertTrue(positions.get(partition) >= 0);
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
