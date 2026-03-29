package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;

import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka 事务消息测试
 *
 * <p><strong>测试策略：</strong>
 * 1. 测试正常事务提交流程
 * 2. 测试事务中止（消息不应被消费）
 * 3. 测试跨主题事务
 * 4. 测试 read_committed 隔离级别
 */
@EmbeddedKafka(
    partitions = 3,
    topics = {"test-txn-topic-1", "test-txn-topic-2"},
    brokerProperties = {
        "transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1"
    }
)
class KafkaTransactionProducerTest {

    @Test
    void testTransactionCommit(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaTransactionProducer producer = new KafkaTransactionProducer(
            embeddedKafkaBroker.getBrokersAsString(),
            "txn-id-1"
        );
        String topic = "test-txn-topic-1";

        // Create consumer with read_committed
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "txn-group-1");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // 必须设置 read_committed 才能过滤未提交事务消息
        consumerConfigs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(topic));
        ContainerTestUtils.waitForAssignment(consumer, 3);

        AtomicInteger receivedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(3);

        new Thread(() -> {
            while (receivedCount.get() < 3) {
                var records = consumer.poll(java.time.Duration.ofMillis(100));
                for (var record : records) {
                    receivedCount.incrementAndGet();
                    latch.countDown();
                }
            }
        }).start();

        // When - commit transaction
        producer.executeTransaction(() -> {
            for (int i = 0; i < 3; i++) {
                producer.sendInTransaction(topic, "key-" + i, "value-" + i);
            }
            return 3;
        });

        // Then - should receive all 3 messages
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(3, receivedCount.get());

        producer.close();
        consumer.close();
    }

    @Test
    void testTransactionAbort(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaTransactionProducer producer = new KafkaTransactionProducer(
            embeddedKafkaBroker.getBrokersAsString(),
            "txn-id-2"
        );
        String topic = "test-txn-topic-1";

        // Create consumer with read_committed
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "txn-group-2");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerConfigs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(topic));
        ContainerTestUtils.waitForAssignment(consumer, 3);

        AtomicInteger receivedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(1);

        new Thread(() -> {
            while (latch.getCount() > 0) {
                var records = consumer.poll(java.time.Duration.ofMillis(100));
                for (var record : records) {
                    receivedCount.incrementAndGet();
                    latch.countDown();
                }
            }
        }).start();

        // When - abort transaction
        try {
            producer.executeTransaction(() -> {
                producer.sendInTransaction(topic, "key", "value");
                throw new RuntimeException("Simulate failure");
            });
            fail("Should have thrown exception");
        } catch (RuntimeException e) {
            // Expected
        }

        // Then - should receive no messages (transaction was aborted)
        assertEquals(0, receivedCount.get());

        producer.close();
        consumer.close();
    }

    @Test
    void testMultiTopicTransaction(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaTransactionProducer producer = new KafkaTransactionProducer(
            embeddedKafkaBroker.getBrokersAsString(),
            "txn-id-3"
        );

        Map<String, List<String[]>> messagesByTopic = new HashMap<>();
        messagesByTopic.put("test-txn-topic-1", Arrays.asList(
            new String[]{"k1", "v1"},
            new String[]{"k2", "v2"}
        ));
        messagesByTopic.put("test-txn-topic-2", Arrays.asList(
            new String[]{"k3", "v3"}
        ));

        // Create consumers for both topics
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "txn-group-3");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerConfigs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(Arrays.asList("test-txn-topic-1", "test-txn-topic-2"));
        ContainerTestUtils.waitForAssignment(consumer, 6); // 3 partitions each

        AtomicInteger receivedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(3);

        new Thread(() -> {
            while (latch.getCount() > 0) {
                var records = consumer.poll(java.time.Duration.ofMillis(100));
                for (var record : records) {
                    receivedCount.incrementAndGet();
                    latch.countDown();
                }
            }
        }).start();

        // When
        producer.sendMultiTopicTransaction(messagesByTopic);

        // Then
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(3, receivedCount.get());

        producer.close();
        consumer.close();
    }

    @Test
    void testBatchSendInTransaction(EmbeddedKafkaBroker embeddedKafkaBroker) throws Exception {
        // Given
        KafkaTransactionProducer producer = new KafkaTransactionProducer(
            embeddedKafkaBroker.getBrokersAsString(),
            "txn-id-4"
        );
        String topic = "test-txn-topic-1";

        List<String[]> messages = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            messages.add(new String[]{"batch-key-" + i, "batch-value-" + i});
        }

        // Create consumer
        Map<String, Object> consumerConfigs = new HashMap<>();
        consumerConfigs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerConfigs.put(ConsumerConfig.GROUP_ID_CONFIG, "txn-batch-group");
        consumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfigs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerConfigs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerConfigs);
        KafkaConsumer<String, String> consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(topic));
        ContainerTestUtils.waitForAssignment(consumer, 3);

        AtomicInteger receivedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(10);

        new Thread(() -> {
            while (latch.getCount() > 0) {
                var records = consumer.poll(java.time.Duration.ofMillis(100));
                for (var record : records) {
                    receivedCount.incrementAndGet();
                    latch.countDown();
                }
            }
        }).start();

        // When
        int sent = producer.sendBatchInTransaction(topic, messages);

        // Then
        assertEquals(10, sent);
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(10, receivedCount.get());

        producer.close();
        consumer.close();
    }
}
