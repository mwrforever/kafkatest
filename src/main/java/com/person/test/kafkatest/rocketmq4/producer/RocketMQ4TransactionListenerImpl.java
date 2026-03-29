package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * RocketMQ 事务监听器实现
 *
 * <p><strong>核心原理：</strong>
 * TransactionListener 负责执行本地事务和检查事务状态。
 *
 * <p><strong>executeLocalTransaction() 方法：</strong>
 * - 在发送半消息成功后调用
 * - 执行本地业务操作（数据库操作等）
 * - 返回事务状态：COMMIT_MESSAGE / ROLLBACK_MESSAGE / UNKNOWN
 *
 * <p><strong>checkLocalTransaction() 方法：</strong>
 * - 当 Broker 未收到事务确认时回调
 * - 用于解决"本地事务执行成功但确认消息丢失"的问题
 * - 通常查询数据库确认事务是否已执行
 *
 * <p><strong>状态说明：</strong>
 * - COMMIT_MESSAGE: 提交事务，消息对消费者可见
 * - ROLLBACK_MESSAGE: 回滚事务，消息被丢弃
 * - UNKNOWN: 未知状态，Broker 会稍后重新检查
 *
 * <p><strong>生产环境注意事项：</strong>
 * 1. executeLocalTransaction() 应快速执行，避免阻塞
 * 2. checkLocalTransaction() 应幂等，防止重复检查
 * 3. 需要记录事务状态到持久化存储
 * 4. 建议使用数据库表存储事务状态
 *
 * @author MQ Learning
 */
public class RocketMQ4TransactionListenerImpl implements TransactionListener {

    /**
     * 存储事务状态（实际生产环境应存储到数据库）
     */
    private final Map<String, TransactionStatus> transactionStatuses = new ConcurrentHashMap<>();

    /**
     * 执行本地事务
     *
     * <p><strong>实现建议：</strong>
     * 1. 执行数据库操作
     * 2. 根据操作结果决定事务状态
     * 3. 记录事务状态到数据库（用于 checkLocalTransaction）
     *
     * @param message 事务消息
     * @param arg    发送时传递的额外参数
     * @return LocalTransactionState 事务状态
     */
    @Override
    public LocalTransactionState executeLocalTransaction(Message message, Object arg) {
        String transactionId = message.getTransactionId();
        System.out.printf("[TX] Execute local transaction: transactionId=%s, arg=%s%n",
            transactionId, arg);

        try {
            // 模拟本地业务操作
            // 在实际实现中，这里应该执行数据库操作

            // 假设业务操作成功
            TransactionStatus status = new TransactionStatus();
            status.setTransactionId(transactionId);
            status.setStatus(Status.COMMITTED);
            status.setArgs(arg != null ? arg.toString() : null);

            transactionStatuses.put(transactionId, status);

            System.out.printf("[TX] Local transaction committed: transactionId=%s%n", transactionId);

            // 返回提交状态，消息将对消费者可见
            return LocalTransactionState.COMMIT_MESSAGE;

        } catch (Exception e) {
            // 本地事务失败，回滚
            System.err.printf("[TX] Local transaction failed: transactionId=%s, error=%s%n",
                transactionId, e.getMessage());

            TransactionStatus status = new TransactionStatus();
            status.setTransactionId(transactionId);
            status.setStatus(Status.ROLLED_BACK);
            transactionStatuses.put(transactionId, status);

            return LocalTransactionState.ROLLBACK_MESSAGE;
        }
    }

    /**
     * 检查本地事务状态
     *
     * <p><strong>使用场景：</strong>
     * - Broker 长时间未收到事务确认
     * - 需要根据存储的事务状态决定提交或回滚
     *
     * @param messageExt 事务消息
     * @return LocalTransactionState 事务状态
     */
    @Override
    public LocalTransactionState checkLocalTransaction(MessageExt messageExt) {
        String transactionId = messageExt.getTransactionId();
        System.out.printf("[TX] Check local transaction: transactionId=%s%n", transactionId);

        TransactionStatus status = transactionStatuses.get(transactionId);

        if (status == null) {
            // 状态未知，需要再次检查
            System.out.printf("[TX] Transaction status unknown: transactionId=%s, return UNKNOWN%n",
                transactionId);
            return LocalTransactionState.UNKNOWN;
        }

        switch (status.getStatus()) {
            case COMMITTED:
                System.out.printf("[TX] Transaction committed: transactionId=%s%n", transactionId);
                return LocalTransactionState.COMMIT_MESSAGE;

            case ROLLED_BACK:
                System.out.printf("[TX] Transaction rolled back: transactionId=%s%n", transactionId);
                return LocalTransactionState.ROLLBACK_MESSAGE;

            case UNKNOWN:
            default:
                System.out.printf("[TX] Transaction unknown: transactionId=%s%n", transactionId);
                return LocalTransactionState.UNKNOWN;
        }
    }

    /**
     * 获取事务状态
     */
    public TransactionStatus getTransactionStatus(String transactionId) {
        return transactionStatuses.get(transactionId);
    }

    /**
     * 清除事务状态（用于测试）
     */
    public void clear() {
        transactionStatuses.clear();
    }

    /**
     * 事务状态枚举
     */
    public enum Status {
        UNKNOWN,
        COMMITTED,
        ROLLED_BACK
    }

    /**
     * 事务状态信息
     */
    public static class TransactionStatus {
        private String transactionId;
        private Status status;
        private String args;
        private long timestamp;

        public TransactionStatus() {
            this.timestamp = System.currentTimeMillis();
        }

        public String getTransactionId() {
            return transactionId;
        }

        public void setTransactionId(String transactionId) {
            this.transactionId = transactionId;
        }

        public Status getStatus() {
            return status;
        }

        public void setStatus(Status status) {
            this.status = status;
        }

        public String getArgs() {
            return args;
        }

        public void setArgs(String args) {
            this.args = args;
        }

        public long getTimestamp() {
            return timestamp;
        }
    }
}