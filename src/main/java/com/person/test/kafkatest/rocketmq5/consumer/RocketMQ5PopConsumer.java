package com.person.test.kafkatest.rocketmq5.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * RocketMQ 5.x Pop 消费模式
 *
 * <p><strong>核心原理：</strong>
 * Pop 模式是 RocketMQ 5.x 引入的新消费模式。
 * 与传统 Push 模式不同，Pop 模式下客户端主动从 Broker 拉取消息，
 * 但对用户来说仍然是"收到消息"的感觉。
 *
 * <p><strong>Pop vs 传统 Push：</strong>
 * - Push：Broker 主动推送，实时性高
 * - Pop：客户端主动拉取，更好的负载均衡
 * - Pop 减少 Broker 压力，适合大规模场景
 */
public class RocketMQ5PopConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;

    public RocketMQ5PopConsumer(String proxyAddr, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(proxyAddr);
    }

    public void subscribe(String topic, String expression) {
        consumer.subscribe(topic, expression);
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
        consumer.start();
    }

    public void shutdown() {
        consumer.shutdown();
    }
}
