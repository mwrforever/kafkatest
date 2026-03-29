package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.common.message.Message;

/**
 * RocketMQ 4.x 事务消息生产者
 *
 * <p><strong>核心原理：</strong>
 * RocketMQ 事务消息是一种半消息机制，用于保证本地事务和消息发送的原子性。
 *
 * <p><strong>事务消息流程：</strong>
 * 1. 发送半消息（Half Message）：消息已发送到 Broker，但消费者不可见
 * 2. 执行本地事务：业务操作
 * 3. 提交或回滚：
 *    - 提交：消息对消费者可见
 *    - 回滚：消息被丢弃
 * 4. Broker 补偿机制：如果未收到确认，定时回调检查本地事务状态
 *
 * <p><strong>与 Kafka 事务对比：</strong>
 * - Kafka 事务：依赖 ZooKeeper/Controller 做协调，Consumer 需要 read_committed
 * - RocketMQ 事务：Broker 主动回调 Producer 检查状态，实现更简单
 *
 * <p><strong>TransactionListener 接口说明：</strong>
 * - executeLocalTransaction(): 执行本地事务，返回 IMMEDIATELY/SUSPEND
 * - checkLocalTransaction(): Broker 回调检查本地事务状态，返回 COMMIT/ROLLBACK/UNKNOWN
 *
 * <p><strong>生产环境调优：</strong>
 * - transactionTimeout: 事务超时时间
 * - transactionCheckInterval: 事务状态检查间隔
 * - transactionCheckMax: 最大检查次数
 *
 * @author MQ Learning
 */
public class RocketMQ4TransactionProducer {

    private final TransactionMQProducer producer;
    private final String producerGroup;

    /**
     * 创建事务生产者
     *
     * @param namesrvAddr        NameServer 地址
     * @param producerGroup       生产者组名
     * @param transactionListener 事务监听器
     */
    public RocketMQ4TransactionProducer(String namesrvAddr, String producerGroup,
                                        TransactionListener transactionListener) {
        this.producerGroup = producerGroup;
        this.producer = new TransactionMQProducer(producerGroup);
        producer.setNamesrvAddr(namesrvAddr);
        producer.setSendMsgTimeout(3000);
        // 设置事务监听器
        producer.setTransactionListener(transactionListener);
        // 事务超时时间（秒）
        producer.setTransactionTimeout(60);
        // 事务检查间隔
        producer.setTransactionCheckInterval(1000);

        start();
    }

    private void start() {
        try {
            producer.start();
            System.out.println("[ROCKETMQ] Transaction Producer started: " + producerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start TransactionMQ producer", e);
        }
    }

    /**
     * 发送事务消息
     *
     * <p><strong>参数说明：</strong>
     * @param topic      目标主题
     * @param tags       消息标签
     * @param keys       消息键
     * @param body       消息体
     * @param args       传递给本地事务的额外参数
     * @return TransactionSendResult 事务发送结果
     *
     * <p><strong>返回结果字段：</strong>
     * - localTransactionState: 本地事务状态
     * - msgId: 消息 ID
     * - offsetMsgId: 物理偏移量 ID
     */
    public TransactionSendResult sendTransaction(String topic, String tags, String keys,
                                                String body, Object args) {
        try {
            Message message = new Message(topic, tags, keys, body.getBytes());

            // 发送事务消息
            TransactionSendResult result = producer.sendMessageInTransaction(message, args);

            System.out.printf("[ROCKETMQ] Transaction send: status=%s, msgId=%s%n",
                result.getLocalTransactionState(),
                result.getMsgId());

            return result;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send transaction message", e);
        }
    }

    /**
     * 发送事务消息（简化版）
     */
    public TransactionSendResult sendTransaction(String topic, String body, Object args) {
        return sendTransaction(topic, "*", "", body, args);
    }

    /**
     * 发送事务消息（带回调）
     */
    public void sendTransactionAsync(String topic, String tags, String keys, String body, Object args,
                                   java.util.function.Consumer<TransactionSendResult> onSuccess,
                                   java.util.function.Consumer<Exception> onFailure) {
        try {
            Message message = new Message(topic, tags, keys, body.getBytes());

            producer.sendMessageInTransaction(message, args, new org.apache.rocketmq.client.producer.TransactionListener() {
                @Override
                public org.apache.rocketmq.client.producer.LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
                    TransactionSendResult result = new TransactionSendResult();
                    result.setMsgId(msg.getMsgId());
                    if (onSuccess != null) {
                        onSuccess.accept(result);
                    }
                    return org.apache.rocketmq.client.producer.LocalTransactionState.COMMIT_MESSAGE;
                }

                @Override
                public org.apache.rocketmq.client.producer.LocalTransactionState checkLocalTransaction(MessageExt msg) {
                    return org.apache.rocketmq.client.producer.LocalTransactionState.COMMIT_MESSAGE;
                }
            });
        } catch (Exception e) {
            if (onFailure != null) {
                onFailure.accept(e);
            }
        }
    }

    /**
     * 关闭生产者
     */
    public void shutdown() {
        producer.shutdown();
        System.out.println("[ROCKETMQ] Transaction Producer shutdown: " + producerGroup);
    }
}