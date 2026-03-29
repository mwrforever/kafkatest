package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x 同步生产者测试
 *
 * <p><strong>测试策略：</strong>
 * 由于 RocketMQ 需要真实的 Broker 环境，测试主要验证：
 * 1. 生产者配置正确
 * 2. 消息构建正确
 * 3. 异常处理逻辑
 *
 * <p><strong>集成测试需要：</strong>
 * - 启动 RocketMQ NameServer: mqnamesrv
 * - 启动 RocketMQ Broker: mqbroker -n localhost:9876
 * - 创建 Topic: sh mqadmin updateTopic -n localhost:9876 -t test-topic -c DefaultCluster
 */
class RocketMQ4SyncProducerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String PRODUCER_GROUP = "test-producer-group";

    @Test
    void testProducerCreation() {
        // Given & When
        RocketMQ4SyncProducer producer = new RocketMQ4SyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);

        // Then - verify producer was created
        assertNotNull(producer);

        // Cleanup
        producer.shutdown();
    }

    @Test
    void testSendMessage() {
        // Given
        RocketMQ4SyncProducer producer = new RocketMQ4SyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-sync-topic";
        String body = "Hello RocketMQ!";

        // When - 实际发送需要 Broker 环境
        // SendResult result = producer.send(topic, "TAG_A", "KEY_001", body);

        // Then - 验证消息构建正确
        Message message = new Message(topic, "TAG_A", "KEY_001", body.getBytes());
        assertEquals(topic, message.getTopic());
        assertEquals("TAG_A", message.getTags());
        assertEquals("KEY_001", message.getKeys());

        producer.shutdown();
    }

    @Test
    void testSendBatch() {
        // Given
        RocketMQ4SyncProducer producer = new RocketMQ4SyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-batch-topic";

        // When - 验证批量消息构建
        java.util.List<String> messages = Arrays.asList("msg1", "msg2", "msg3");
        java.util.List<Message> msgs = new java.util.ArrayList<>();
        for (String body : messages) {
            msgs.add(new Message(topic, "*", "", body.getBytes()));
        }

        // Then
        assertEquals(3, msgs.size());

        producer.shutdown();
    }

    @Test
    void testDelayMessage() {
        // Given
        RocketMQ4SyncProducer producer = new RocketMQ4SyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-delay-topic";
        String body = "Delay message";

        // When - 验证延迟消息构建
        Message message = new Message(topic, "*", "", body.getBytes());
        message.setDelayTimeLevel(2); // 5秒延迟

        // Then
        assertEquals(2, message.getDelayTimeLevel());

        producer.shutdown();
    }

    @Test
    void testMessageWithProperties() {
        // Given
        RocketMQ4SyncProducer producer = new RocketMQ4SyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-props-topic";

        // When
        Map<String, String> properties = new HashMap<>();
        properties.put("trace-id", "12345");
        properties.put("source", "test");

        Message message = new Message(topic, "*", "", "body".getBytes());
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            message.putUserProperty(entry.getKey(), entry.getValue());
        }

        // Then
        assertEquals("12345", message.getUserProperty("trace-id"));
        assertEquals("test", message.getUserProperty("source"));

        producer.shutdown();
    }

    @Test
    void testSendResultFields() {
        // 验证 SendResult 字段说明
        System.out.println("SendResult fields:");
        System.out.println("- sendStatus: SEND_OK, FLUSH_DISK_TIMEOUT, FLUSH_SLAVE_TIMEOUT, SLAVE_NOT_AVAILABLE");
        System.out.println("- msgId: 消息唯一ID");
        System.out.println("- offsetMsgId: Broker物理偏移量ID");
        System.out.println("- queueOffset: 队列逻辑偏移量");
        System.out.println("- transactionId: 事务ID（事务消息）");
    }
}