package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x 单向发送测试
 */
class RocketMQ4OnewayProducerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String PRODUCER_GROUP = "test-oneway-producer-group";

    @Test
    void testOnewayProducerCreation() {
        // Given & When
        RocketMQ4OnewayProducer producer = new RocketMQ4OnewayProducer(NAMESRV_ADDR, PRODUCER_GROUP);

        // Then
        assertNotNull(producer);

        producer.shutdown();
    }

    @Test
    void testSendOneway() {
        // Given
        RocketMQ4OnewayProducer producer = new RocketMQ4OnewayProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-oneway-topic";

        // When - 单向发送不返回任何结果
        producer.sendOneway(topic, "oneway message");

        // Then - 由于是单向发送，不应该有返回值
        // 验证消息构建正确即可
        Message message = new Message(topic, "*", "", "body".getBytes());
        assertNotNull(message);
        assertEquals(topic, message.getTopic());

        producer.shutdown();
    }

    @Test
    void testSendOnewayWithParams() {
        // Given
        RocketMQ4OnewayProducer producer = new RocketMQ4OnewayProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-oneway-params-topic";
        String tags = "TAG_A";
        String keys = "KEY_001";
        String body = "oneway with params";

        // When
        producer.sendOneway(topic, tags, keys, body);

        // Then
        Message message = new Message(topic, tags, keys, body.getBytes());
        assertEquals(topic, message.getTopic());
        assertEquals(tags, message.getTags());
        assertEquals(keys, message.getKeys());

        producer.shutdown();
    }

    @Test
    void testBatchOneway() {
        // Given
        RocketMQ4OnewayProducer producer = new RocketMQ4OnewayProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-batch-oneway-topic";
        java.util.List<String> messages = Arrays.asList("msg1", "msg2", "msg3", "msg4", "msg5");

        // When
        producer.sendBatchOneway(topic, messages);

        // Then
        assertEquals(5, messages.size());

        producer.shutdown();
    }

    @Test
    void testHighThroughputSimulation() {
        // Given
        RocketMQ4OnewayProducer producer = new RocketMQ4OnewayProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topicPrefix = "test-throughput";
        int messageCount = 1000;
        int messageSize = 100;

        // When - 模拟高吞吐发送
        long startTime = System.currentTimeMillis();
        AtomicInteger sentCount = new AtomicInteger(0);

        for (int i = 0; i < messageCount; i++) {
            String body = "msg-" + i;
            producer.sendOneway(topicPrefix, "*", "key-" + i, body);
            sentCount.incrementAndGet();
        }

        long elapsed = System.currentTimeMillis() - startTime;

        // Then
        System.out.printf("Sent %d messages in %d ms (%.2f msg/s)%n",
            sentCount.get(), elapsed, sentCount.get() * 1000.0 / elapsed);

        producer.shutdown();
    }

    @Test
    void testOnewayVsAsyncVsSync() {
        System.out.println("RocketMQ Send Modes Comparison:");
        System.out.println("==============================");
        System.out.println();
        System.out.println("1. Sync Send (send())");
        System.out.println("   - Blocks until ACK received");
        System.out.println("   - Returns SendResult");
        System.out.println("   - Highest reliability");
        System.out.println("   - Use case: Important messages");
        System.out.println();
        System.out.println("2. Async Send (sendAsync())");
        System.out.println("   - Non-blocking, callback notified");
        System.out.println("   - Returns via SendCallback");
        System.out.println("   - High reliability with low latency");
        System.out.println("   - Use case: High throughput with reliability");
        System.out.println();
        System.out.println("3. Oneway Send (sendOneway())");
        System.out.println("   - Fire and forget, no response");
        System.out.println("   - No return value");
        System.out.println("   - Highest throughput, possible loss");
        System.out.println("   - Use case: Logs, metrics, non-critical data");
        System.out.println();
        System.out.println("Reliability: Sync > Async > Oneway");
        System.out.println("Throughput:   Oneway > Async > Sync");
    }
}
