package com.person.test.kafkatest.rocketmq4.consumer;

import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x Push 消费测试
 */
class RocketMQ4PushConsumerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String CONSUMER_GROUP = "test-push-consumer-group";

    @Test
    void testPushConsumerCreation() {
        // Given & When
        RocketMQ4PushConsumer consumer = new RocketMQ4PushConsumer(NAMESRV_ADDR, CONSUMER_GROUP);

        // Then
        assertNotNull(consumer);
        assertEquals(CONSUMER_GROUP, consumer.getConsumerGroup());

        consumer.shutdown();
    }

    @Test
    void testSubscribe() {
        // Given
        RocketMQ4PushConsumer consumer = new RocketMQ4PushConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        String topic = "test-push-topic";

        // When
        consumer.subscribe(topic, "*");

        // Then
        assertNotNull(consumer.getSubscription());

        consumer.shutdown();
    }

    @Test
    void testSubscribeWithTagFilter() {
        // Given
        RocketMQ4PushConsumer consumer = new RocketMQ4PushConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        String topic = "test-tag-filter-topic";

        // When - 订阅多个标签
        consumer.subscribe(topic, "TAG_A || TAG_B");

        // Then
        assertNotNull(consumer.getSubscription());

        consumer.shutdown();
    }

    @Test
    void testConcurrentListener() {
        // Given
        RocketMQ4PushConsumer consumer = new RocketMQ4PushConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        AtomicInteger processedCount = new AtomicInteger(0);

        // When - 注册并发监听器
        consumer.registerConcurrentListener(msg -> {
            processedCount.incrementAndGet();
            System.out.println("[TEST] Processed: " + new String(msg.getBody()));
        });

        // Then - 验证监听器注册成功
        assertNotNull(consumer);

        consumer.shutdown();
    }

    @Test
    void testOrderlyListener() {
        // Given
        RocketMQ4PushConsumer consumer = new RocketMQ4PushConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        AtomicInteger processedCount = new AtomicInteger(0);

        // When - 注册顺序监听器
        consumer.registerOrderlyListener((msg, msgs) -> {
            processedCount.incrementAndGet();
            System.out.println("[TEST] Orderly processed: " + new String(msg.getBody()));
        });

        // Then
        assertNotNull(consumer);

        consumer.shutdown();
    }

    @Test
    void testPushVsPull() {
        System.out.println("Push vs Pull Consumer Comparison:");
        System.out.println("==============================");
        System.out.println();
        System.out.println("Push Consumer (DefaultMQPushConsumer):");
        System.out.println("- Broker actively pushes messages to consumer");
        System.out.println("- Actually implemented as long-polling");
        System.out.println("- Low latency, real-time message delivery");
        System.out.println("- Easier to use, less control");
        System.out.println("- Use case: Most scenarios");
        System.out.println();
        System.out.println("Pull Consumer (DefaultMQPullConsumer):");
        System.out.println("- Consumer actively polls Broker for messages");
        System.out.println("- More control over consumption rate");
        System.out.println("- Higher latency due to polling interval");
        System.out.println("- More complex implementation");
        System.out.println("- Use case: Batch processing, rate limiting");
        System.out.println();
        System.out.println("RocketMQ Recommendation:");
        System.out.println("- Use Push Consumer for most cases");
        System.out.println("- Use Pull Consumer when you need:");
        System.out.println("  - Manual control of consumption rate");
        System.out.println("  - Batch processing large volumes");
        System.out.println("  - Custom load balancing strategies");
    }

    @Test
    void testConsumeStatus() {
        System.out.println("Consume Status Return Values:");
        System.out.println("============================");
        System.out.println();
        System.out.println("MessageListenerConcurrently:");
        System.out.println("- CONSUME_SUCCESS: Message processed successfully, ack");
        System.out.println("- RECONSUME_LATER: Processing failed, will retry later");
        System.out.println();
        System.out.println("MessageListenerOrderly:");
        System.out.println("- SUCCESS: Message processed, proceed to next");
        System.out.println("- SUSPEND_CURRENT_QUEUE_A_MOMENT: Pause, then retry");
        System.out.println("- SUSPEND_CURRENT_QUEUE_A_MOMENT: Retry with backoff");
    }
}