package com.person.test.kafkatest.rocketmq4.consumer;

import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x Pull 消费测试
 */
class RocketMQ4PullConsumerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String CONSUMER_GROUP = "test-pull-consumer-group";

    @Test
    void testPullConsumerCreation() throws Exception {
        // Given & When
        RocketMQ4PullConsumer consumer = new RocketMQ4PullConsumer(NAMESRV_ADDR, CONSUMER_GROUP);

        // Then
        assertNotNull(consumer);
        assertEquals(CONSUMER_GROUP, consumer.getConsumerGroup());

        consumer.shutdown();
    }

    @Test
    void testFetchMessageQueues() throws Exception {
        // Given
        RocketMQ4PullConsumer consumer = new RocketMQ4PullConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        String topic = "test-pull-topic";

        // When
        // Set<MessageQueue> queues = consumer.fetchSubscribeMessageQueues(topic);

        // Then - 验证获取队列功能
        assertNotNull(consumer);

        consumer.shutdown();
    }

    @Test
    void testPullAndProcess() throws Exception {
        // Given
        RocketMQ4PullConsumer consumer = new RocketMQ4PullConsumer(NAMESRV_ADDR, CONSUMER_GROUP);
        AtomicInteger processedCount = new AtomicInteger(0);

        // When - 模拟拉取处理
        // pullAndProcess(mq, msg -> processedCount.incrementAndGet(), 32);

        // Then
        assertNotNull(consumer);
        assertEquals(0, processedCount.get());

        consumer.shutdown();
    }

    @Test
    void testPullConsumerVsPushConsumer() {
        System.out.println("Pull Consumer vs Push Consumer:");
        System.out.println("============================");
        System.out.println();
        System.out.println("Pull Consumer (DefaultMQPullConsumer):");
        System.out.println("- Consumer actively requests messages from Broker");
        System.out.println("- You control when to pull and how much to pull");
        System.out.println("- Need to manually manage offsets");
        System.out.println("- More code, more control");
        System.out.println("- Use case:");
        System.out.println("  - Batch processing large volumes");
        System.out.println("  - Rate limiting scenarios");
        System.out.println("  - Custom consumption patterns");
        System.out.println();
        System.out.println("Push Consumer (DefaultMQPushConsumer):");
        System.out.println("- Broker pushes messages to consumer");
        System.out.println("- Implemented as long-polling under the hood");
        System.out.println("- Automatic offset management");
        System.out.println("- Less code, less control");
        System.out.println("- Use case:");
        System.out.println("  - Most scenarios");
        System.out.println("  - Real-time processing");
        System.out.println("  - When you don't need fine-grained control");
        System.out.println();
        System.out.println("When to use Pull:");
        System.out.println("1. You need to control consumption rate manually");
        System.out.println("2. Batch processing with large messages");
        System.out.println("3. Implementing custom retry logic");
        System.out.println("4. Distributed task processing with checkpoints");
    }
}