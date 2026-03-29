package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.*;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * KafkaSyncProducer 单元测试
 *
 * <p><strong>测试策略：</strong>
 * 1. 使用 @EmbeddedKafka 启动嵌入式 Kafka Broker
 * 2. 发送消息后，通过消费者验证消息是否成功发送
 * 3. 验证消息的 topic、key、value、partition、offset 等元数据
 */
@EmbeddedKafka(partitions = 3, topics = {"test-sync-topic"})
class KafkaSyncProducerTest {

    @Test
    void testSyncSend(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaSyncProducer producer = new KafkaSyncProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-sync-topic";
        String key = "test-key";
        String value = "test-value";

        // Create consumer to verify message
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "test-sync-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        org.apache.kafka.clients.consumer.Consumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(java.util.Collections.singletonList(topic));

        // Poll to ensure consumer is subscribed and assigned
        consumer.poll(java.time.Duration.ofMillis(100));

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
        var result = producer.sendSync(topic, key, value);

        // Then
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(received.get());
        assertEquals(key, received.get().key());
        assertEquals(value, received.get().value());
        assertEquals(topic, result.getRecordMetadata().topic());
        assertTrue(result.getRecordMetadata().offset() >= 0);

        producer.close();
        consumer.close();
    }

    @Test
    void testSendWithHeaders(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaSyncProducer producer = new KafkaSyncProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-sync-topic";
        String key = "header-key";
        String value = "header-value";
        Headers headers = new org.apache.kafka.common.header.internals.RecordHeaders();
        headers.add("trace-id", "12345".getBytes());
        headers.add("source", "test".getBytes());

        // Create consumer
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "test-header-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        org.apache.kafka.clients.consumer.Consumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(java.util.Collections.singletonList(topic));

        // Poll to ensure consumer is subscribed and assigned
        consumer.poll(java.time.Duration.ofMillis(100));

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
        producer.sendWithHeaders(topic, key, value, headers);

        // Then
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(received.get());
        assertEquals(key, received.get().key());
        assertEquals(value, received.get().value());
        assertEquals("12345", new String(received.get().headers().lastHeader("trace-id").value()));
        assertEquals("test", new String(received.get().headers().lastHeader("source").value()));

        producer.close();
        consumer.close();
    }

    @Test
    void testSendToPartition(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaSyncProducer producer = new KafkaSyncProducer(embeddedKafkaBroker.getBrokersAsString());
        String topic = "test-sync-topic";
        int partition = 0;
        String key = "partition-key";
        String value = "partition-value";

        // When
        var result = producer.sendToPartition(topic, partition, key, value);

        // Then
        assertNotNull(result.getRecordMetadata().offset());
        assertEquals(partition, result.getRecordMetadata().partition());
        assertEquals(topic, result.getRecordMetadata().topic());

        producer.close();
    }
}
