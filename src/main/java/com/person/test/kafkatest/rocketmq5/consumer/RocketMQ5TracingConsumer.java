package com.person.test.kafkatest.rocketmq5.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * RocketMQ 5.x 轨迹追踪消费者
 *
 * <p><strong>核心原理：</strong>
 * 5.x 版本提供了更好的轨迹追踪支持。
 * 可以追踪消息从生产到消费的全过程。
 */
public class RocketMQ5TracingConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;

    public RocketMQ5TracingConsumer(String proxyAddr, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(proxyAddr);
        // 开启轨迹追踪
        consumer.setEnableTracing(true);
    }

    public void subscribe(String topic, String expression) {
        consumer.subscribe(topic, expression);
    }

    public void registerListener(java.util.function.Consumer<MessageExt> processor) {
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                // 追踪消息信息
                System.out.printf("[TRACE] msgId=%s, topic=%s, tags=%s%n",
                    msg.getMsgId(), msg.getTopic(), msg.getTags());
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
