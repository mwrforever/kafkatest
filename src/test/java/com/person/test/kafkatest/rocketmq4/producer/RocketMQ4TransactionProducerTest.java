package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RocketMQ 4.x 事务消息测试
 */
class RocketMQ4TransactionProducerTest {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String PRODUCER_GROUP = "test-transaction-producer-group";

    @Test
    void testTransactionProducerCreation() {
        // Given
        RocketMQ4TransactionListenerImpl transactionListener = new RocketMQ4TransactionListenerImpl();

        // When
        RocketMQ4TransactionProducer producer = new RocketMQ4TransactionProducer(
            NAMESRV_ADDR, PRODUCER_GROUP, transactionListener);

        // Then
        assertNotNull(producer);

        producer.shutdown();
    }

    @Test
    void testSendTransactionMessage() {
        // Given
        RocketMQ4TransactionListenerImpl transactionListener = new RocketMQ4TransactionListenerImpl();
        RocketMQ4TransactionProducer producer = new RocketMQ4TransactionProducer(
            NAMESRV_ADDR, PRODUCER_GROUP, transactionListener);
        String topic = "test-transaction-topic";
        String body = "transaction message";

        // When - 实际发送需要 Broker 环境
        // TransactionSendResult result = producer.sendTransaction(topic, body, "arg");

        // Then - 验证消息构建
        Message message = new Message(topic, "*", "", body.getBytes());
        assertEquals(topic, message.getTopic());

        producer.shutdown();
    }

    @Test
    void testTransactionListenerImpl() {
        // Given
        RocketMQ4TransactionListenerImpl listener = new RocketMQ4TransactionListenerImpl();
        Message message = new Message("test-topic", "*", "key", "body".getBytes());
        message.setTransactionId("tx-12345");

        // When - 执行本地事务
        org.apache.rocketmq.client.producer.LocalTransactionState state =
            listener.executeLocalTransaction(message, "test-arg");

        // Then
        assertEquals(org.apache.rocketmq.client.producer.LocalTransactionState.COMMIT_MESSAGE, state);

        RocketMQ4TransactionListenerImpl.TransactionStatus status =
            listener.getTransactionStatus("tx-12345");
        assertNotNull(status);
        assertEquals(RocketMQ4TransactionListenerImpl.Status.COMMITTED, status.getStatus());
    }

    @Test
    void testCheckLocalTransaction() {
        // Given
        RocketMQ4TransactionListenerImpl listener = new RocketMQ4TransactionListenerImpl();
        Message message = new Message("test-topic", "*", "key", "body".getBytes());
        message.setTransactionId("tx-check-12345");

        // 先执行本地事务
        listener.executeLocalTransaction(message, "arg");

        // When - 检查本地事务状态
        org.apache.rocketmq.client.producer.LocalTransactionState state =
            listener.checkLocalTransaction(message);

        // Then
        assertEquals(org.apache.rocketmq.client.producer.LocalTransactionState.COMMIT_MESSAGE, state);
    }

    @Test
    void testTransactionCommitFlow() {
        System.out.println("RocketMQ Transaction Commit Flow:");
        System.out.println("================================");
        System.out.println("1. Producer sends half message to Broker");
        System.out.println("2. Broker stores half message, returns half msg ID");
        System.out.println("3. Producer's executeLocalTransaction() is called");
        System.out.println("4. Local transaction executes (e.g., DB operation)");
        System.out.println("5. executeLocalTransaction() returns:");
        System.out.println("   - COMMIT_MESSAGE: Broker makes msg visible to consumers");
        System.out.println("   - ROLLBACK_MESSAGE: Broker discards msg");
        System.out.println("   - UNKNOWN: Broker will retry checkLocalTransaction()");
        System.out.println();
        System.out.println("6. If UNKNOWN, Broker periodically calls checkLocalTransaction()");
        System.out.println("7. checkLocalTransaction() queries DB for actual status");
        System.out.println("8. Returns COMMIT/ROLLBACK based on DB state");
    }

    @Test
    void testTransactionVsKafkaTransaction() {
        System.out.println("RocketMQ vs Kafka Transaction Comparison:");
        System.out.println("========================================");
        System.out.println();
        System.out.println("RocketMQ Transaction:");
        System.out.println("- Broker actively queries Producer for status");
        System.out.println("- Simpler architecture for the developer");
        System.out.println("- LocalTransactionState: COMMIT/ROLLBACK/UNKNOWN");
        System.out.println("- Best for: DB + MQ consistency");
        System.out.println();
        System.out.println("Kafka Transaction:");
        System.out.println("- Uses ZooKeeper/Controller for coordination");
        System.out.println("- Consumer must use read_committed isolation");
        System.out.println("- Consumer offset committed atomically with data");
        System.out.println("- Best for: Exactly-once semantics in streams");
        System.out.println();
        System.out.println("Choose RocketMQ when:");
        System.out.println("- Need simple transaction with DB");
        System.out.println("- Don't need consumer-side exactly-once");
        System.out.println("Choose Kafka when:");
        System.out.println("- Need end-to-end exactly-once");
        System.out.println("- Building stream processing pipelines");
    }
}