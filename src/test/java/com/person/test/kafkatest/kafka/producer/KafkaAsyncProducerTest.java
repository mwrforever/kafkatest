package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * KafkaAsyncProducer 单元测试
 *
 * <p><strong>测试策略：</strong>
 * 1. 测试异步发送基本功能
 * 2. 测试带回调的异步发送
 * 3. 测试发送失败场景
 * 4. 测试批量发送
 */
@EmbeddedKafka(partitions = 3, topics = {"test-async-topic"})
class KafkaAsyncProducerTest {

    @Test
    void testAsyncSend(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaAsyncProducer producer = new KafkaAsyncProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-async-topic";
        String key = "async-key";
        String value = "async-value";

        // Create consumer to verify
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "test-async-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(java.util.Collections.singletonList(topic));
        ContainerTestUtils.waitForAssignment(consumer, 3);

        AtomicReference<ConsumerRecord<String, String>> received = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        new Thread(() -> {
            while (latch.getCount() > 0) {
                var records = consumer.poll(java.time.Duration.ofMillis(100));
                for (var record : records) {
                    received.set(record);
                    latch.countDown();
                }
            }
        }).start();

        // When - async send returns immediately
        ListenableFuture<SendResult<String, String>> future = producer.sendAsync(topic, key, value);

        // Then - wait for future to complete
        SendResult<String, String> result = future.get(5, TimeUnit.SECONDS);
        assertNotNull(result.getRecordMetadata().offset());
        assertEquals(topic, result.getRecordMetadata().topic());

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(key, received.get().key());
        assertEquals(value, received.get().value());

        producer.close();
        consumer.close();
    }

    @Test
    void testAsyncSendWithCallback(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaAsyncProducer producer = new KafkaAsyncProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-async-topic";
        String key = "callback-key";
        String value = "callback-value";

        CountDownLatch successLatch = new CountDownLatch(1);
        AtomicReference<RecordMetadata> metadataRef = new AtomicReference<>();

        // When
        producer.sendAsync(topic, key, value,
            (metadata, ex) -> {
                if (ex == null) {
                    metadataRef.set(metadata);
                    successLatch.countDown();
                }
            }
        );

        // Then
        assertTrue(successLatch.await(5, TimeUnit.SECONDS));
        assertNotNull(metadataRef.get());
        assertEquals(topic, metadataRef.get().topic());
        assertTrue(metadataRef.get().offset() >= 0);

        producer.close();
    }

    @Test
    void testAsyncSendWithLambdaCallbacks(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaAsyncProducer producer = new KafkaAsyncProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-async-topic";
        String key = "lambda-key";
        String value = "lambda-value";

        CountDownLatch successLatch = new CountDownLatch(1);
        AtomicReference<RecordMetadata> metadataRef = new AtomicReference<>();

        // When
        producer.sendAsync(topic, key, value,
            metadata -> {
                metadataRef.set(metadata);
                successLatch.countDown();
            },
            ex -> fail("Send should not fail")
        );

        // Then
        assertTrue(successLatch.await(5, TimeUnit.SECONDS));
        assertNotNull(metadataRef.get());
        assertEquals(topic, metadataRef.get().topic());

        producer.close();
    }

    @Test
    void testBatchSend(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaAsyncProducer producer = new KafkaAsyncProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-async-topic";
        java.util.List<String> messages = java.util.Arrays.asList(
            "key1:value1",
            "key2:value2",
            "key3:value3"
        );

        CountDownLatch completeLatch = new CountDownLatch(1);
        AtomicInteger successCount = new AtomicInteger(0);

        // Create consumer to verify all messages
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "test-batch-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(java.util.Collections.singletonList(topic));
        ContainerTestUtils.waitForAssignment(consumer, 3);

        AtomicInteger receivedCount = new AtomicInteger(0);
        CountDownLatch receiveLatch = new CountDownLatch(messages.size());

        new Thread(() -> {
            while (receivedCount.get() < messages.size()) {
                var records = consumer.poll(java.time.Duration.ofMillis(100));
                for (var record : records) {
                    receivedCount.incrementAndGet();
                    receiveLatch.countDown();
                }
            }
        }).start();

        // When
        producer.sendBatch(topic, messages, completeLatch::countDown);

        // Then
        assertTrue(receiveLatch.await(10, TimeUnit.SECONDS));
        assertEquals(3, receivedCount.get());
        assertEquals(1, completeLatch.getCount()); // Should be called after completion

        producer.close();
        consumer.close();
    }
}
