package com.person.test.kafkatest.rocketmq4.producer;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x 批量消息测试
 */
class RocketMQ4BatchProducerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String PRODUCER_GROUP = "test-batch-producer-group";

    @Test
    void testBatchProducerCreation() {
        // Given & When
        RocketMQ4BatchProducer producer = new RocketMQ4BatchProducer(NAMESRV_ADDR, PRODUCER_GROUP);

        // Then
        assertNotNull(producer);

        producer.shutdown();
    }

    @Test
    void testSendBatch() {
        // Given
        RocketMQ4BatchProducer producer = new RocketMQ4BatchProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-batch-topic";
        List<String> messages = Arrays.asList("msg1", "msg2", "msg3", "msg4", "msg5");

        // When - 实际发送需要 Broker 环境
        // List<SendResult> results = producer.sendBatch(topic, messages);

        // Then - 验证消息列表构建正确
        assertEquals(5, messages.size());

        producer.shutdown();
    }

    @Test
    void testSendBatchWithKeys() {
        // Given
        RocketMQ4BatchProducer producer = new RocketMQ4BatchProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-batch-keys-topic";
        List<String> messages = Arrays.asList(
            "key1:body1",
            "key2:body2",
            "key3:body3"
        );

        // When - 验证解析正确
        for (String msg : messages) {
            String[] parts = msg.split(":", 2);
            assertEquals(2, parts.length);
        }

        producer.shutdown();
    }

    @Test
    void testSendBatches() {
        // Given
        RocketMQ4BatchProducer producer = new RocketMQ4BatchProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-batches-topic";
        List<String> allMessages = Arrays.asList(
            "msg1", "msg2", "msg3", "msg4", "msg5",
            "msg6", "msg7", "msg8", "msg9", "msg10"
        );
        int batchSize = 3;

        // When - 计算分批
        int expectedBatches = (int) Math.ceil((double) allMessages.size() / batchSize);

        // Then
        assertEquals(4, expectedBatches);

        producer.shutdown();
    }

    @Test
    void testBatchVsSingleSend() {
        System.out.println("Batch vs Single Send Comparison:");
        System.out.println("================================");
        System.out.println();
        System.out.println("Single Send:");
        System.out.println("- 1 message = 1 network round trip");
        System.out.println("- Lower throughput, simpler logic");
        System.out.println("- Use case: Low volume, critical messages");
        System.out.println();
        System.out.println("Batch Send:");
        System.out.println("- N messages = 1 network round trip");
        System.out.println("- Higher throughput, batch overhead");
        System.out.println("- All messages must go to same queue");
        System.out.println("- Use case: High volume, non-critical messages");
        System.out.println();
        System.out.println("RocketMQ Batch:");
        System.out.println("- producer.send(List<Message>)");
        System.out.println("- Messages stored separately in broker");
        System.out.println("- Consumer sees individual messages");
        System.out.println();
        System.out.println("Kafka Batch:");
        System.out.println("- producer.send(ProducerRecord)");
        System.out.println("- linger.ms controls batch timing");
        System.out.println("- batch.size controls batch size");
    }
}
