package com.person.test.kafkatest.rocketmq4.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * RocketMQ 4.x Tag 过滤消费者
 *
 * <p><strong>核心原理：</strong>
 * Tag 是 RocketMQ 提供的轻量级消息过滤机制。
 * 消费者在订阅时指定 Tag 表达式，Broker 只推送匹配的消息。
 *
 * <p><strong>Tag 表达式：</strong>
 * - * 或 null：匹配所有 Tag
 * - tag1：精确匹配 tag1
 * - tag1 || tag2：匹配 tag1 或 tag2
 * - tag1 && tag2：同时匹配 tag1 和 tag2（通常不使用）
 *
 * <p><strong>使用场景：</strong>
 * 1. 订单通知：TAG_CREATE, TAG_PAY, TAG_SHIP, TAG_COMPLETE
 * 2. 消息分类：TAG_PRIORITY, TAG_NORMAL, TAG_BULK
 * 3. 业务类型：TAG_USER, TAG_SYSTEM, TAG_AUDIT
 *
 * @author MQ Learning
 */
public class RocketMQ4TagFilterConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;

    public RocketMQ4TagFilterConsumer(String namesrvAddr, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(namesrvAddr);
        consumer.setConsumeThreadMin(20);
        consumer.setConsumeThreadMax(64);
    }

    /**
     * 订阅主题并指定 Tag 过滤
     *
     * @param topic         主题名
     * @param tagExpression Tag 表达式
     *                      - "TAG_A"：只接收 TAG_A
     *                      - "TAG_A || TAG_B"：接收 TAG_A 或 TAG_B
     *                      - "*"：接收所有消息
     */
    public void subscribe(String topic, String tagExpression) {
        try {
            consumer.subscribe(topic, tagExpression);
            System.out.println("[TAG] Subscribed: topic=" + topic + ", tags=" + tagExpression);
        } catch (Exception e) {
            throw new RuntimeException("Failed to subscribe", e);
        }
    }

    public void registerListener(java.util.function.Consumer<MessageExt> processor) {
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                processor.accept(msg);
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
    }

    public void start() {
        try {
            consumer.start();
            System.out.println("[TAG] Consumer started: " + consumerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start", e);
        }
    }

    public void shutdown() {
        consumer.shutdown();
    }
}
