package com.person.test.kafkatest.rocketmq4.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.consumer.listener.MessageListenerOrderly;
import org.apache.rocketmq.common.message.MessageExt;

import java.util.function.Consumer;

/**
 * RocketMQ 4.x Push 模式消费者
 *
 * <p><strong>核心原理：</strong>
 * Push 模式是 RocketMQ 推荐的使用方式，消息由 Broker 主动推送给消费者。
 * 消费者通过注册 MessageListener 来处理消息，实现实时消息处理。
 *
 * <p><strong>Push vs Pull 模式：</strong>
 * - Push（推送）：Broker 主动推送消息给消费者，延迟低，实时性高
 * - Pull（拉取）：消费者主动从 Broker 拉取消息，可控性强
 *
 * <p><strong>RocketMQ Push 实现：</strong>
 * - 实际上是"长轮询"实现，不是真正的推送
 * - 消费者发送长轮询请求，Broker 有消息时立即返回
 * - 无消息时，Broker 阻塞请求直到超时或新消息到来
 *
 * <p><strong>MessageListener 接口：</strong>
 * 1. MessageListenerConcurrently：并发消费，多线程并行处理
 * 2. MessageListenerOrderly：顺序消费，单线程按队列顺序处理
 *
 * <p><strong>生产环境调优：</strong>
 * - consumeThreadMin / consumeThreadMax：消费线程数
 * - pullBatchSize：拉取批量大小
 * - consumeMessageBatchMaxSize：单次消费最大消息数
 * - maxReconsumeTimes：最大重试次数
 *
 * @author MQ Learning
 */
public class RocketMQ4PushConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;

    /**
     * 创建 Push 消费者
     *
     * @param namesrvAddr  NameServer 地址
     * @param consumerGroup 消费者组名
     */
    public RocketMQ4PushConsumer(String namesrvAddr, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(namesrvAddr);
        // 消费线程数
        consumer.setConsumeThreadMin(20);
        consumer.setConsumeThreadMax(64);
        // 拉取批量大小
        consumer.setPullBatchSize(32);
        // 单次消费最大消息数
        consumer.setConsumeMessageBatchMaxSize(1);
        // 最大重试次数
        consumer.setMaxReconsumeTimes(3);
    }

    /**
     * 订阅主题
     *
     * @param topic  主题名
     * @param subExpression 订阅表达式（Tag 过滤）
     *                      - * 表示所有标签
     *                      - tag1 || tag2 表示多个标签
     */
    public void subscribe(String topic, String subExpression) {
        try {
            consumer.subscribe(topic, subExpression);
            System.out.println("[ROCKETMQ] Subscribed: topic=" + topic + ", expression=" + subExpression);
        } catch (Exception e) {
            throw new RuntimeException("Failed to subscribe topic", e);
        }
    }

    /**
     * 注册并发消费监听器
     *
     * <p>多个线程并行消费，吞吐量高，但消息顺序不保证
     *
     * @param processor 消息处理器
     */
    public void registerConcurrentListener(Consumer<MessageExt> processor) {
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                try {
                    processor.accept(msg);
                } catch (Exception e) {
                    System.err.println("[ROCKETMQ] Message processing failed: " + e.getMessage());
                    // 返回 RECONSUME_LATER，消息会被重新投递
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            // 返回 SUCCESS，消息被确认消费
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
    }

    /**
     * 注册顺序消费监听器
     *
     * <p>单线程按队列顺序消费，保证同一队列内消息有序
     *
     * @param processor 消息处理器
     */
    public void registerOrderlyListener(java.util.function.BiConsumer<MessageExt, java.util.List<MessageExt>> processor) {
        consumer.registerMessageListener((MessageListenerOrderly) (msgs, context) -> {
            // 顺序消费时，通常按队列顺序处理
            for (MessageExt msg : msgs) {
                try {
                    processor.accept(msg, msgs);
                } catch (Exception e) {
                    System.err.println("[ROCKETMQ] Orderly message processing failed: " + e.getMessage());
                    return ConsumeOrderlyStatus.SUSPEND_CURRENT_QUEUE_A_MOMENT;
                }
            }
            return ConsumeOrderlyStatus.SUCCESS;
        });
    }

    /**
     * 启动消费者
     */
    public void start() {
        try {
            consumer.start();
            System.out.println("[ROCKETMQ] Push Consumer started: " + consumerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start consumer", e);
        }
    }

    /**
     * 关闭消费者
     */
    public void shutdown() {
        consumer.shutdown();
        System.out.println("[ROCKETMQ] Push Consumer shutdown: " + consumerGroup);
    }

    /**
     * 获取消费者组名
     */
    public String getConsumerGroup() {
        return consumerGroup;
    }

    /**
     * 获取订阅信息
     */
    public String getSubscription() {
        return consumer.getSubscription().toString();
    }
}