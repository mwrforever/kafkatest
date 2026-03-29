package com.person.test.kafkatest.rocketmq4.consumer;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x 集群消费测试
 */
class RocketMQ4ClusterConsumerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String CONSUMER_GROUP = "test-cluster-group";

    @Test
    void testClusterConsumerCreation() {
        // Given & When
        RocketMQ4ClusterConsumer consumer = new RocketMQ4ClusterConsumer(NAMESRV_ADDR, CONSUMER_GROUP);

        // Then
        assertNotNull(consumer);
        assertEquals(CONSUMER_GROUP, consumer.getConsumerGroup());

        consumer.shutdown();
    }

    @Test
    void testClusterConsumerSubscribe() {
        // Given
        RocketMQ4ClusterConsumer consumer = new RocketMQ4ClusterConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        String topic = "test-cluster-topic";

        // When
        consumer.subscribe(topic, "*");

        // Then
        assertNotNull(consumer);

        consumer.shutdown();
    }

    @Test
    void testClusterConsumerListener() {
        // Given
        RocketMQ4ClusterConsumer consumer = new RocketMQ4ClusterConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        AtomicInteger processedCount = new AtomicInteger(0);

        // When
        consumer.registerListener(msg -> {
            processedCount.incrementAndGet();
            System.out.println("[TEST] Processed: " + new String(msg.getBody()));
        });

        // Then
        assertNotNull(consumer);

        consumer.shutdown();
    }

    @Test
    void testClusteringVsBroadcasting() {
        System.out.println("Clustering vs Broadcasting:");
        System.out.println("========================");
        System.out.println();
        System.out.println("Clustering (Default):");
        System.out.println("- One message processed by ONE consumer in group");
        System.out.println("- Load balanced across consumers");
        System.out.println("- Higher reliability, fault tolerance");
        System.out.println("- Use case: Most scenarios, order processing");
        System.out.println();
        System.out.println("Broadcasting:");
        System.out.println("- One message processed by ALL consumers");
        System.out.println("- Each consumer gets full message set");
        System.out.println("- No load balancing");
        System.out.println("- Use case: Notifications, cache updates");
        System.out.println();
        System.out.println("Rebalance:");
        System.out.println("- Triggers when consumer count changes");
        System.out.println("- May cause brief pause in consumption");
        System.out.println("- RocketMQ handles automatically");
    }
}
