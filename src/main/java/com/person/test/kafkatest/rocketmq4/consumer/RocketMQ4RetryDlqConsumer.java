package com.person.test.kafkatest.rocketmq4.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;

import java.util.function.Consumer;

/**
 * RocketMQ 4.x 重试与死信队列消费者
 *
 * <p><strong>核心原理：</strong>
 * 当消息消费失败时，RocketMQ 会自动进行重试。超过最大重试次数后，
 * 消息会进入死信队列（Dead Letter Queue），需要单独处理。
 *
 * <p><strong>重试机制：</strong>
 * 1. 消费失败返回 RECONSUME_LATER
 * 2. 消息延迟重新投递（间隔时间递增）
 * 3. 默认重试 16 次（可配置）
 * 4. 超过最大重试次数后进入死信队列
 *
 * <p><strong>死信队列（DLQ）：</strong>
 * - Topic 命名：%DLQ%ConsumerGroupName
 * - 存储消费失败且超过最大重试次数的消息
 * - 需要单独消费处理
 * - 不会自动删除
 *
 * <p><strong>重试间隔：</strong>
 * RocketMQ 定时重试，间隔时间配置：
 * - messageDelayLevel=1s 5s 10s 30s 1m 2m 3m 4m 5m ...
 * - 实际间隔根据配置和重试次数计算
 *
 * @author MQ Learning
 */
public class RocketMQ4RetryDlqConsumer {

    private final DefaultMQPushConsumer consumer;
    private final DefaultMQPushConsumer dlqConsumer;
    private final String consumerGroup;
    private final int maxReconsumeTimes;

    /**
     * 创建重试与死信消费者
     *
     * @param namesrvAddr        NameServer 地址
     * @param consumerGroup      消费者组名
     * @param maxReconsumeTimes 最大重试次数
     */
    public RocketMQ4RetryDlqConsumer(String namesrvAddr, String consumerGroup, int maxReconsumeTimes) {
        this.consumerGroup = consumerGroup;
        this.maxReconsumeTimes = maxReconsumeTimes;

        // 主消费者
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(namesrvAddr);
        consumer.setConsumeThreadMin(20);
        consumer.setConsumeThreadMax(64);
        // 设置最大重试次数
        consumer.setMaxReconsumeTimes(maxReconsumeTimes);

        // 死信队列消费者
        // 死信 Topic 命名：%DLQ%ConsumerGroupName
        String dlqTopic = "%DLQ%" + consumerGroup;
        this.dlqConsumer = new DefaultMQPushConsumer(consumerGroup + "_DLQ");
        dlqConsumer.setNamesrvAddr(namesrvAddr);
        dlqConsumer.setConsumeThreadMin(10);
        dlqConsumer.setConsumeThreadMax(32);
    }

    /**
     * 订阅主题
     */
    public void subscribe(String topic, String subExpression) {
        try {
            consumer.subscribe(topic, subExpression);
            System.out.println("[RETRY] Subscribed: topic=" + topic);
        } catch (Exception e) {
            throw new RuntimeException("Failed to subscribe", e);
        }
    }

    /**
     * 订阅死信队列
     */
    public void subscribeDlq() {
        String dlqTopic = "%DLQ%" + consumerGroup;
        try {
            dlqConsumer.subscribe(dlqTopic, "*");
            System.out.println("[DLQ] Subscribed to DLQ: topic=" + dlqTopic);
        } catch (Exception e) {
            throw new RuntimeException("Failed to subscribe DLQ", e);
        }
    }

    /**
     * 注册消息处理器（主消费）
     *
     * @param processor     消息处理器
     * @param retryProcessor 重试处理器（可选）
     */
    public void registerListener(Consumer<MessageExt> processor, Consumer<MessageExt> retryProcessor) {
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                try {
                    processor.accept(msg);
                } catch (Exception e) {
                    // 获取重试次数
                    int reconsumeTimes = msg.getReconsumeTimes();
                    System.err.printf("[RETRY] Processing failed: reconsumeTimes=%d, max=%d%n",
                        reconsumeTimes, maxReconsumeTimes);

                    if (reconsumeTimes >= maxReconsumeTimes) {
                        // 超过最大重试次数，消息将进入死信队列
                        System.err.println("[RETRY] Max retry exceeded, message will go to DLQ");
                    }

                    // 返回重试
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
    }

    /**
     * 注册死信队列处理器
     */
    public void registerDlqListener(Consumer<MessageExt> dlqProcessor) {
        dlqConsumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                try {
                    dlqProcessor.accept(msg);
                } catch (Exception e) {
                    System.err.println("[DLQ] DLQ processing failed: " + e.getMessage());
                    // 死信队列消息处理失败，可能需要人工介入
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
    }

    /**
     * 获取重试次数信息
     */
    public int getMaxReconsumeTimes() {
        return maxReconsumeTimes;
    }

    /**
     * 获取死信 Topic 名称
     */
    public String getDlqTopic() {
        return "%DLQ%" + consumerGroup;
    }

    /**
     * 启动消费者
     */
    public void start() {
        try {
            consumer.start();
            dlqConsumer.start();
            System.out.println("[RETRY] Retry/DLQ Consumer started: " + consumerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start", e);
        }
    }

    /**
     * 关闭消费者
     */
    public void shutdown() {
        consumer.shutdown();
        dlqConsumer.shutdown();
        System.out.println("[RETRY] Retry/DLQ Consumer shutdown: " + consumerGroup);
    }
}
