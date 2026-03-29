package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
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
 * KafkaCallbackProducer 单元测试
 *
 * <p><strong>测试策略：</strong>
 * 1. 测试基本 Callback 机制
 * 2. 测试同步等待 Callback 完成
 * 3. 测试多条消息批量发送并等待
 * 4. 测试发送失败场景
 */
@EmbeddedKafka(partitions = 3, topics = {"test-callback-topic"})
class KafkaCallbackProducerTest {

    @Test
    void testSendWithCallback(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaCallbackProducer producer = new KafkaCallbackProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-callback-topic";
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<RecordMetadata> metadataRef = new AtomicReference<>();
        AtomicReference<Exception> exceptionRef = new AtomicReference<>();

        // When
        producer.sendWithCallback(topic, "key1", "value1", (metadata, exception) -> {
            if (exception == null) {
                metadataRef.set(metadata);
            } else {
                exceptionRef.set(exception);
            }
            latch.countDown();
        });

        // Then
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(metadataRef.get());
        assertEquals(topic, metadataRef.get().topic());
        assertTrue(metadataRef.get().offset() >= 0);
        assertNull(exceptionRef.get());

        producer.close();
    }

    @Test
    void testSendAndWait(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaCallbackProducer producer = new KafkaCallbackProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-callback-topic";

        // When
        SendResult<String, String> result = producer.sendAndWait(topic, "key2", "value2");

        // Then
        assertNotNull(result.getRecordMetadata().offset());
        assertEquals(topic, result.getRecordMetadata().topic());

        producer.close();
    }

    @Test
    void testSendInline(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaCallbackProducer producer = new KafkaCallbackProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-callback-topic";
        CountDownLatch successLatch = new CountDownLatch(1);
        AtomicReference<RecordMetadata> metadataRef = new AtomicReference<>();

        // When
        producer.sendInline(topic, "key3", "value3",
            metadata -> {
                metadataRef.set(metadata);
                successLatch.countDown();
            },
            ex -> fail("Should not fail")
        );

        // Then
        assertTrue(successLatch.await(5, TimeUnit.SECONDS));
        assertNotNull(metadataRef.get());
        assertEquals(topic, metadataRef.get().topic());

        producer.close();
    }

    @Test
    void testSendAllAndWait(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaCallbackProducer producer = new KafkaCallbackProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-callback-topic";
        java.util.List<String[]> messages = java.util.Arrays.asList(
            new String[]{"k1", "v1"},
            new String[]{"k2", "v2"},
            new String[]{"k3", "v3"}
        );

        // Create consumer to verify
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "test-callback-batch-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(java.util.Collections.singletonList(topic));
        ContainerTestUtils.waitForAssignment(consumer, 3);

        AtomicInteger receivedCount = new AtomicInteger(0);
        CountDownLatch receiveLatch = new CountDownLatch(3);

        new Thread(() -> {
            while (receivedCount.get() < 3) {
                var records = consumer.poll(java.time.Duration.ofMillis(100));
                for (var record : records) {
                    receivedCount.incrementAndGet();
                    receiveLatch.countDown();
                }
            }
        }).start();

        // When
        java.util.List<SendResult<String, String>> results = producer.sendAllAndWait(topic, messages, 5000);

        // Then
        assertEquals(3, results.size());
        assertTrue(receiveLatch.await(5, TimeUnit.SECONDS));
        assertEquals(3, receivedCount.get());

        producer.close();
        consumer.close();
    }

    @Test
    void testSendWithRetry(EmbeddedKafkaBroker embeddedKafkaBroker) {
        // Given
        KafkaCallbackProducer producer = new KafkaCallbackProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-callback-topic";

        // When
        boolean success = producer.sendWithRetry(topic, "retry-key", "retry-value", 3);

        // Then
        assertTrue(success);

        producer.close();
    }
}
