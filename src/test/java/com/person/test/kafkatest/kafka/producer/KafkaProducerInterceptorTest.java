package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 拦截器测试
 */
@EmbeddedKafka(partitions = 3, topics = {"test-interceptor-topic"})
class KafkaProducerInterceptorTest {

    @Test
    void testTracingInterceptor(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaProducerInterceptor producer = new KafkaProducerInterceptor(
            embeddedKafkaBroker.getBrokersAsString()
        );
        String topic = "test-interceptor-topic";

        // Create consumer to verify trace header
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "test-interceptor-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(topic));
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

        // When
        producer.send(topic, "trace-key", "trace-value");

        // Then
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(received.get());

        // Verify trace header was added by TracingProducerInterceptor
        Header traceHeader = received.get().headers().lastHeader("trace-id");
        assertNotNull(traceHeader, "Trace ID header should be present");
        String traceId = new String(traceHeader.value(), StandardCharsets.UTF_8);
        assertTrue(traceId.startsWith("kafka-interceptor-"),
            "Trace ID should start with 'kafka-interceptor-', got: " + traceId);

        System.out.println("Received trace-id: " + traceId);

        producer.close();
        consumer.close();
    }

    @Test
    void testInterceptorWithHeaders(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaProducerInterceptor producer = new KafkaProducerInterceptor(
            embeddedKafkaBroker.getBrokersAsString()
        );
        String topic = "test-interceptor-topic";

        RecordHeaders headers = new RecordHeaders();
        headers.add("original-header", "original-value".getBytes(StandardCharsets.UTF_8));

        // Create consumer
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "test-headers-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(topic));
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

        // When
        producer.sendWithHeaders(topic, "key", "value", headers);

        // Then
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(received.get());

        // Original header should be preserved
        Header originalHeader = received.get().headers().lastHeader("original-header");
        assertNotNull(originalHeader);
        assertEquals("original-value", new String(originalHeader.value(), StandardCharsets.UTF_8));

        // Trace header should be added by interceptor
        Header traceHeader = received.get().headers().lastHeader("trace-id");
        assertNotNull(traceHeader);

        producer.close();
        consumer.close();
    }
}