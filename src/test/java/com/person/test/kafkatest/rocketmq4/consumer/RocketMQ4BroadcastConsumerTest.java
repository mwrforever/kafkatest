package com.person.test.kafkatest.rocketmq4.consumer;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x 广播消费测试
 */
class RocketMQ4BroadcastConsumerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String CONSUMER_GROUP = "test-broadcast-group";

    @Test
    void testBroadcastConsumerCreation() {
        // Given & When
        RocketMQ4BroadcastConsumer consumer = new RocketMQ4BroadcastConsumer(NAMESRV_ADDR, CONSUMER_GROUP);

        // Then
        assertNotNull(consumer);
        assertEquals(CONSUMER_GROUP, consumer.getConsumerGroup());

        consumer.shutdown();
    }

    @Test
    void testBroadcastSubscribe() {
        // Given
        RocketMQ4BroadcastConsumer consumer = new RocketMQ4BroadcastConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        String topic = "test-broadcast-topic";

        // When
        consumer.subscribe(topic, "*");

        // Then
        assertNotNull(consumer);

        consumer.shutdown();
    }

    @Test
    void testBroadcastListener() {
        // Given
        RocketMQ4BroadcastConsumer consumer = new RocketMQ4BroadcastConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        AtomicInteger processedCount = new AtomicInteger(0);

        // When
        consumer.registerListener(msg -> {
            processedCount.incrementAndGet();
        });

        // Then
        assertNotNull(consumer);

        consumer.shutdown();
    }

    @Test
    void testBroadcastVsCluster() {
        System.out.println("Broadcasting vs Clustering:");
        System.out.println("=========================");
        System.out.println();
        System.out.println("Broadcasting:");
        System.out.println("- Every consumer in the group receives ALL messages");
        System.out.println("- No message distribution/balancing");
        System.out.println("- Use case: Config sync, cache updates, notifications");
        System.out.println("- Cons: Higher resource usage, no retry mechanism");
        System.out.println();
        System.out.println("Clustering:");
        System.out.println("- Messages distributed across consumers in group");
        System.out.println("- Each message processed by ONE consumer");
        System.out.println("- Use case: Most scenarios, order processing");
        System.out.println("- Pros: Efficient, fault tolerant, supports retry");
    }
}