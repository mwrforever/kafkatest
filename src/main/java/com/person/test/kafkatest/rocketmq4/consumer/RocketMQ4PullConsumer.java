package com.person.test.kafkatest.rocketmq4.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullResult;
import org.apache.rocketmq.client.consumer.store.OffsetStore;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.common.protocol.heartbeat.MessageModel;

import java.util.*;

/**
 * RocketMQ 4.x Pull 模式消费者
 *
 * <p><strong>核心原理：</strong>
 * Pull 模式下，消费者主动从 Broker 拉取消息。
 * 消费者完全控制拉取时机和速度，适合需要自定义消费逻辑的场景。
 *
 * <p><strong>Pull vs Push 模式：</strong>
 * - Push：由 Broker 主动推送消息，实时性高，代码简单
 * - Pull：消费者主动拉取，可控性强，可实现批量消费
 *
 * <p><strong>Pull 模式特点：</strong>
 * 1. 主动控制：消费者自己决定何时拉取、拉取多少
 * 2. 批量处理：可以一次拉取多条消息批量处理
 * 3. 流量控制：通过拉取间隔控制消费速度
 * 4. 复杂度高：需要自行管理偏移量
 *
 * <p><strong>生产环境调优：</strong>
 * - pullInterval: 拉取间隔
 * - pullBatchSize: 拉取批量大小
 * - consumeMessageBatchMaxSize: 单次消费最大数量
 *
 * @author MQ Learning
 */
public class RocketMQ4PullConsumer {

    private final DefaultMQPullConsumer consumer;
    private final String consumerGroup;
    private final Map<MessageQueue, Long> offsetTable = new HashMap<>();

    /**
     * 创建 Pull 消费者
     *
     * @param namesrvAddr  NameServer 地址
     * @param consumerGroup 消费者组名
     */
    public RocketMQ4PullConsumer(String namesrvAddr, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.consumer = new DefaultMQPullConsumer(consumerGroup);
        consumer.setNamesrvAddr(namesrvAddr);
        // 设置消费模式
        consumer.setMessageModel(MessageModel.CLUSTERING);
    }

    /**
     * 获取指定主题的队列
     */
    public Set<MessageQueue> fetchSubscribeMessageQueues(String topic) throws Exception {
        return consumer.fetchSubscribeMessageQueues(topic);
    }

    /**
     * 拉取消息
     *
     * <p><strong>参数说明：</strong>
     * @param mq         消息队列
     * @param offset    拉取起始偏移量
     * @param maxMsgNum 最大拉取消息数
     * @return PullResult 拉取结果
     */
    public PullResult pull(MessageQueue mq, long offset, int maxMsgNum) throws Exception {
        return consumer.pull(mq, "*", offset, maxMsgNum);
    }

    /**
     * 拉取消息（带表达式过滤）
     */
    public PullResult pull(MessageQueue mq, String subExpression, long offset, int maxMsgNum) throws Exception {
        return consumer.pull(mq, subExpression, offset, maxMsgNum);
    }

    /**
     * 同步拉取并处理消息
     *
     * @param mq           消息队列
     * @param processor    消息处理器
     * @param maxPullSize  最大拉取数量
     */
    public void pullAndProcess(MessageQueue mq, java.util.function.Consumer<org.apache.rocketmq.common.message.MessageExt> processor,
                            int maxPullSize) {
        try {
            long offset = getOffset(mq);

            PullResult pullResult = consumer.pull(mq, "*", offset, maxPullSize);

            switch (pullResult.getPullStatus()) {
                case FOUND:
                    // 处理消息
                    for (org.apache.rocketmq.common.message.MessageExt msg : pullResult.getMsgFoundList()) {
                        processor.accept(msg);
                    }
                    // 更新偏移量
                    updateOffset(mq, pullResult.getNextBeginOffset());
                    break;

                case NO_NEW_MSG:
                case NO_MATCHED_MSG:
                    System.out.println("[PULL] No new messages or no matched messages");
                    break;

                case OFFSET_ILLEGAL:
                    System.out.println("[PULL] Offset illegal, resetting to latest");
                    updateOffset(mq, 0);
                    break;
            }
        } catch (Exception e) {
            System.err.println("[PULL] Pull failed: " + e.getMessage());
        }
    }

    /**
     * 持续拉取消息
     *
     * @param topic     主题
     * @param processor 消息处理器
     */
    public void pullLoop(String topic, java.util.function.Consumer<org.apache.rocketmq.common.message.MessageExt> processor) {
        try {
            Set<MessageQueue> queues = fetchSubscribeMessageQueues(topic);
            System.out.println("[PULL] Found " + queues.size() + " queues for topic: " + topic);

            while (!queues.isEmpty()) {
                Iterator<MessageQueue> iterator = queues.iterator();
                while (iterator.hasNext()) {
                    MessageQueue mq = iterator.next();
                    pullAndProcess(mq, processor, 32);
                }
            }
        } catch (Exception e) {
            System.err.println("[PULL] Pull loop failed: " + e.getMessage());
        }
    }

    /**
     * 获取队列当前偏移量
     */
    public long getOffset(MessageQueue mq) {
        return offsetTable.getOrDefault(mq, 0L);
    }

    /**
     * 更新队列偏移量
     */
    public void updateOffset(MessageQueue mq, long offset) {
        offsetTable.put(mq, offset);
        System.out.println("[PULL] Updated offset: queue=" + mq + ", offset=" + offset);
    }

    /**
     * 启动消费者
     */
    public void start() throws Exception {
        consumer.start();
        System.out.println("[ROCKETMQ] Pull Consumer started: " + consumerGroup);
    }

    /**
     * 关闭消费者
     */
    public void shutdown() {
        consumer.shutdown();
        System.out.println("[ROCKETMQ] Pull Consumer shutdown: " + consumerGroup);
    }

    /**
     * 获取消费者组
     */
    public String getConsumerGroup() {
        return consumerGroup;
    }
}