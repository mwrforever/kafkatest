package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 精确一次语义测试
 */
@EmbeddedKafka(
    partitions = 1,
    topics = {"test-exactly-once-input", "test-exactly-once-output"},
    brokerProperties = {
        "transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1"
    }
)
class KafkaExactlyOnceConsumerTest {

    @Test
    void testExactlyOnceWithTransaction(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String inputTopic = "test-exactly-once-input";
        String outputTopic = "test-exactly-once-output";
        String transactionalId = "exactly-once-txn-" + System.currentTimeMillis();
        String groupId = "exactly-once-group";

        // Send test messages
        sendMessages(bootstrapServers, inputTopic, 5);

        Thread.sleep(500);

        // Create exactly-once consumer
        KafkaExactlyOnceConsumer consumer = new KafkaExactlyOnceConsumer(
            bootstrapServers, transactionalId, groupId
        );
        consumer.subscribe(Collections.singletonList(inputTopic));

        // Create result consumer
        Map<String, Object> resultConsumerConfigs = new HashMap<>();
        resultConsumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        resultConsumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "result-group");
        resultConsumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        resultConsumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        resultConsumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        resultConsumerConfigs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());

        DefaultKafkaConsumerFactory<String, String> resultConsumerFactory =
            new DefaultKafkaConsumerFactory<>(resultConsumerConfigs);
        KafkaConsumer<String, String> resultConsumer = resultConsumerFactory.createConsumer();
        resultConsumer.subscribe(Collections.singletonList(outputTopic));

        AtomicInteger resultCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(5);

        new Thread(() -> {
            while (latch.getCount() > 0) {
                var records = resultConsumer.poll(Duration.ofMillis(100));
                for (var record : records) {
                    resultCount.incrementAndGet();
                    latch.countDown();
                }
            }
        }).start();

        // When
        Thread consumerThread = new Thread(() -> {
            consumer.consumeExactlyOnce(
                record -> {
                    // 处理消息：转换为大写
                    return record.value().toUpperCase();
                },
                outputTopic
            );
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(30, TimeUnit.SECONDS));
        assertEquals(5, resultCount.get());

        consumerThread.interrupt();
        consumer.close();
        resultConsumer.close();
    }

    @Test
    void testExactlyOnceWithIdempotence(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-exactly-once-input";
        String transactionalId = "idempotence-txn-" + System.currentTimeMillis();
        String groupId = "idempotence-group";

        // Send test messages
        sendMessages(bootstrapServers, topic, 10);

        Thread.sleep(500);

        // Create idempotent consumer
        KafkaExactlyOnceConsumer consumer = new KafkaExactlyOnceConsumer(
            bootstrapServers, transactionalId, groupId
        );
        consumer.subscribe(Collections.singletonList(topic));

        AtomicInteger processedCount = new AtomicInteger(0);
        Set<String> processedMessages = ConcurrentHashMap.newKeySet();
        CountDownLatch latch = new CountDownLatch(10);

        // When
        Thread consumerThread = new Thread(() -> {
            consumer.consumeWithIdempotence(record -> {
                String messageId = String.format("%s-%d-%d",
                    record.topic(), record.partition(), record.offset());

                // 模拟重复消费检测
                if (processedMessages.contains(messageId)) {
                    System.out.printf("[TEST] Duplicate detected: %s%n", messageId);
                    return;
                }

                processedMessages.add(messageId);
                processedCount.incrementAndGet();
                latch.countDown();

                return record.value().toUpperCase();
            });
        });
        consumerThread.start();

        // Then
        assertTrue(latch.await(30, TimeUnit.SECONDS));
        assertEquals(10, processedCount.get());

        consumerThread.interrupt();
        consumer.close();
    }

    @Test
    void testReadCommittedIsolation(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        String bootstrapServers = embeddedKafkaBroker.getBrokersAsString();
        String topic = "test-exactly-once-input";

        // Create producer to send transactional messages
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "test-txn-" + System.currentTimeMillis());

        KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);
        producer.initTransactions();

        // Send committed message
        producer.beginTransaction();
        producer.send(new ProducerRecord<>(topic, "committed-key", "committed-value"));
        producer.commitTransaction();

        // Send uncommitted message (in transaction but not committed)
        producer.beginTransaction();
        producer.send(new ProducerRecord<>(topic, "uncommitted-key", "uncommitted-value"));
        // Don't commit - abort instead

        producer.close();

        Thread.sleep(500);

        // Create consumer with READ_COMMITTED
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "isolation-test-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerConfigs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(topic));

        // When
        AtomicInteger count = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(1);

        new Thread(() -> {
            var records = consumer.poll(Duration.ofMillis(1000));
            count.set(records.count());
            latch.countDown();
        }).start();

        // Then - should only see committed message, not uncommitted one
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(1, count.get()); // Only the committed message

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
