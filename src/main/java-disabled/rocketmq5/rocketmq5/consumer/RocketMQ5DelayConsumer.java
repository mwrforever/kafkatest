package com.person.test.kafkatest.rocketmq5.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * RocketMQ 5.x 延迟消息消费
 *
 * <p><strong>核心原理：</strong>
 * 5.x 版本对延迟消息有更好的支持。
 * 延迟消息在延迟时间到达前不可见，消费端正常订阅即可。
 */
public class RocketMQ5DelayConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;

    public RocketMQ5DelayConsumer(String proxyAddr, String consumerGroup) {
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
