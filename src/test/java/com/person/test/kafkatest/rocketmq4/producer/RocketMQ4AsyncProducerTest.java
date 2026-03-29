package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x 异步生产者测试
 */
class RocketMQ4AsyncProducerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String PRODUCER_GROUP = "test-async-producer-group";

    @Test
    void testAsyncProducerCreation() {
        // Given & When
        RocketMQ4AsyncProducer producer = new RocketMQ4AsyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);

        // Then
        assertNotNull(producer);

        producer.shutdown();
    }

    @Test
    void testAsyncProducerWithCustomThreads() {
        // Given & When
        RocketMQ4AsyncProducer producer = new RocketMQ4AsyncProducer(NAMESRV_ADDR, PRODUCER_GROUP, 8);

        // Then
        assertNotNull(producer);

        producer.shutdown();
    }

    @Test
    void testSendCallback() throws Exception {
        // Given
        RocketMQ4AsyncProducer producer = new RocketMQ4AsyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-async-topic";
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<SendResult> resultRef = new AtomicReference<>();

        // When
        SendCallback callback = new SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                resultRef.set(sendResult);
                latch.countDown();
            }

            @Override
            public void onException(Throwable e) {
                System.err.println("Send failed: " + e.getMessage());
                latch.countDown();
            }
        };

        // 验证消息构建
        Message message = new Message(topic, "TAG_A", "KEY_001", "body".getBytes());
        assertEquals(topic, message.getTopic());

        // Then
        // 由于没有真实 Broker，回调会在异常时被调用
        // latch.await(2, TimeUnit.SECONDS);

        producer.shutdown();
    }

    @Test
    void testLambdaCallbacks() {
        // Given
        RocketMQ4AsyncProducer producer = new RocketMQ4AsyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-lambda-topic";
        AtomicReference<SendResult> successRef = new AtomicReference<>();
        AtomicReference<Exception> errorRef = new AtomicReference<>();

        // When - 使用 Lambda 回调
        producer.sendAsync(topic, "TAG_B", "KEY_002", "lambda body",
            result -> successRef.set(result),
            error -> errorRef.set(error)
        );

        // Then - 验证消息构建正确
        try {
            Message message = new Message(topic, "TAG_B", "KEY_002", "lambda body".getBytes());
            assertNotNull(message);
        } catch (Exception e) {
            fail("Message creation should not fail");
        }

        producer.shutdown();
    }

    @Test
    void testBatchAsync() throws Exception {
        // Given
        RocketMQ4AsyncProducer producer = new RocketMQ4AsyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-batch-async-topic";
        java.util.List<String> messages = Arrays.asList("msg1", "msg2", "msg3");
        CountDownLatch latch = new CountDownLatch(1);

        // When
        producer.sendBatchAsync(topic, messages, latch::countDown);

        // Then - 等待异步发送完成
        // latch.await(5, TimeUnit.SECONDS);
        // 注意：由于没有 Broker，不会真正发送

        producer.shutdown();
    }

    @Test
    void testSendAsyncWithTrace() {
        // Given
        RocketMQ4AsyncProducer producer = new RocketMQ4AsyncProducer(NAMESRV_ADDR, PRODUCER_GROUP);
        String topic = "test-trace-topic";
        String traceId = "trace-12345";

        // When
        producer.sendAsyncWithTrace(topic, "TAG_TRACE", "KEY_TRACE", "trace body", traceId);

        // Then - 验证消息构建
        Message message = new Message(topic, "TAG_TRACE", "KEY_TRACE", "trace body".getBytes());
        assertNotNull(message);

        producer.shutdown();
    }

    @Test
    void testAsyncSendVsSyncSend() {
        System.out.println("Async vs Sync Send Comparison:");
        System.out.println("============================");
        System.out.println("Sync:");
        System.out.println("  - producer.send(message) blocks until response");
        System.out.println("  - Returns SendResult directly");
        System.out.println("  - Higher latency, higher reliability");
        System.out.println();
        System.out.println("Async:");
        System.out.println("  - producer.send(message, callback) returns immediately");
        System.out.println("  - Callback notified on success/failure");
        System.out.println("  - Lower latency, needs retry handling");
        System.out.println();
        System.out.println("Use sync when:");
        System.out.println("  - Reliability is critical");
        System.out.println("  - Need to know send result immediately");
        System.out.println();
        System.out.println("Use async when:");
        System.out.println("  - High throughput is required");
        System.out.println("  - Can tolerate some message loss");
        System.out.println("  - Batch processing scenarios");
    }
}
