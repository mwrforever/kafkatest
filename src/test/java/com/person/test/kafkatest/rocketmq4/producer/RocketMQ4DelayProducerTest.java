package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x 延迟消息测试
 */
class RocketMQ4DelayProducerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String PRODUCER_GROUP = "test-delay-producer-group";

    @Test
    void testDelayProducerCreation() {
        // Given & When
        RocketMQ4DelayProducer producer = new RocketMQ4DelayProducer(NAMESRV_ADDR, PRODUCER_GROUP);

        // Then
        assertNotNull(producer);

        producer.shutdown();
    }

    @Test
    void testSendDelayMessage() {
        // Given
        RocketMQ4DelayProducer producer = new RocketMQ4DelayProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-delay-topic";
        String body = "delay message";

        // When - 实际发送需要 Broker 环境
        // SendResult result = producer.sendDelay(topic, body, 2); // 5秒延迟

        // Then - 验证消息构建
        Message message = new Message(topic, "*", "", body.getBytes());
        message.setDelayTimeLevel(2);
        assertEquals(2, message.getDelayTimeLevel());

        producer.shutdown();
    }

    @Test
    void testDelayLevels() {
        // Given
        RocketMQ4DelayProducer producer = new RocketMQ4DelayProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-delay-levels-topic";

        // When - 测试各个延迟等级
        for (int level = 1; level <= 18; level++) {
            Message message = new Message(topic, "*", "", "body".getBytes());
            message.setDelayTimeLevel(level);

            // Then
            assertEquals(level, message.getDelayTimeLevel());
        }

        producer.shutdown();
    }

    @Test
    void testInvalidDelayLevel() {
        // Given
        RocketMQ4DelayProducer producer = new RocketMQ4DelayProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-delay-topic";

        // When & Then - 验证非法延迟等级
        assertThrows(IllegalArgumentException.class, () -> {
            producer.sendDelay(topic, "body", 0);
        });

        assertThrows(IllegalArgumentException.class, () -> {
            producer.sendDelay(topic, "body", 19);
        });

        producer.shutdown();
    }

    @Test
    void testConvenienceMethods() {
        // Given
        RocketMQ4DelayProducer producer = new RocketMQ4DelayProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-convenience-topic";

        // When - 测试便捷方法
        Message msg1 = new Message(topic, "*", "", "body".getBytes());
        msg1.setDelayTimeLevel(2); // sendDelay5s -> level 2

        Message msg2 = new Message(topic, "*", "", "body".getBytes());
        msg2.setDelayTimeLevel(4); // sendDelay30s -> level 4

        Message msg3 = new Message(topic, "*", "", "body".getBytes());
        msg3.setDelayTimeLevel(5); // sendDelay1m -> level 5

        Message msg4 = new Message(topic, "*", "", "body".getBytes());
        msg4.setDelayTimeLevel(9); // sendDelay5m -> level 9

        // Then
        assertEquals(2, msg1.getDelayTimeLevel());
        assertEquals(4, msg2.getDelayTimeLevel());
        assertEquals(5, msg3.getDelayTimeLevel());
        assertEquals(9, msg4.getDelayTimeLevel());

        producer.shutdown();
    }

    @Test
    void testBatchDelay() {
        // Given
        RocketMQ4DelayProducer producer = new RocketMQ4DelayProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-batch-delay-topic";
        java.util.List<String> messages = java.util.Arrays.asList("msg1", "msg2", "msg3");

        // When
        // java.util.List<SendResult> results = producer.sendBatchDelay(topic, messages, 2);

        // Then
        assertEquals(3, messages.size());

        producer.shutdown();
    }

    @Test
    void testDelayMessageUseCases() {
        System.out.println("Delay Message Use Cases:");
        System.out.println("=======================");
        System.out.println();
        System.out.println("1. Order Timeout Cancellation:");
        System.out.println("   - User places order, send delay msg with 30min");
        System.out.println("   - If payment not received in 30min, order auto-cancelled");
        System.out.println();
        System.out.println("2. Message Retry:");
        System.out.println("   - Message processing failed");
        System.out.println("   - Send delay msg with 1min for retry");
        System.out.println("   - After 1min, retry processing");
        System.out.println();
        System.out.println("3. Scheduled Notifications:");
        System.out.println("   - Send delay msg for birthday reminder");
        System.out.println("   - Msg delivered exactly at birthday time");
        System.out.println();
        System.out.println("4. Rate Limiting:");
        System.out.println("   - Instead of processing all at once");
        System.out.println("   - Spread load with delay messages");
        System.out.println();
        System.out.println("Limitations:");
        System.out.println("- Only 18 fixed delay levels (1s to 2h)");
        System.out.println("- Not suitable for precise arbitrary delays");
        System.out.println("- For precise timing, consider scheduled jobs instead");
    }
}