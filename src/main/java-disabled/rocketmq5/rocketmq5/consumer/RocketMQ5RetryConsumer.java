package com.person.test.kafkatest.rocketmq5.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * RocketMQ 5.x 重试机制消费者
 *
 * <p><strong>核心原理：</strong>
 * 5.x 版本的重试机制更加智能。
 * - 支持更精细的重试间隔配置
 * - 支持 reattach 模式重新消费
 */
public class RocketMQ5RetryConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;
    private final int maxReconsumeTimes;

    public RocketMQ5RetryConsumer(String proxyAddr, String consumerGroup, int maxReconsumeTimes) {
        this.consumerGroup = consumerGroup;
        this.maxReconsumeTimes = maxReconsumeTimes;
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(proxyAddr);
        consumer.setMaxReconsumeTimes(maxReconsumeTimes);
    }

    public void subscribe(String topic, String expression) {
        consumer.subscribe(topic, expression);
    }

    public void registerListener(java.util.function.Consumer<MessageExt> processor) {
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                try {
                    processor.accept(msg);
                } catch (Exception e) {
                    // 重试处理
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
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
