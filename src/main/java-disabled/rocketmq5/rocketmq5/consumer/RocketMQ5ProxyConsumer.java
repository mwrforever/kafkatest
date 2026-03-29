package com.person.test.kafkatest.rocketmq5.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * RocketMQ 5.x Proxy Consumer
 *
 * <p><strong>核心原理：</strong>
 * RocketMQ 5.x Consumer 通过 gRPC 与 Proxy 通信。
 * Proxy 负责处理消息拉取、过滤等，简化客户端逻辑。
 *
 * <p><strong>5.x Pop Consumer：</strong>
 * 5.x 引入了新的 Pop 消费模式，改变了消息消费流程。
 * - 传统：Push 模式，Broker 推送
 * - Pop 模式：客户端主动拉取，但逻辑上是推的感觉
 *
 * @author MQ Learning
 */
public class RocketMQ5ProxyConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;

    public RocketMQ5ProxyConsumer(String proxyAddr, String consumerGroup, String accessKey, String secretKey) {
        this.consumerGroup = consumerGroup;
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(proxyAddr);
        consumer.setConsumeThreadMin(20);
        consumer.setConsumeThreadMax(64);
    }

    public void subscribe(String topic, String subExpression) {
        try {
            consumer.subscribe(topic, subExpression);
        } catch (Exception e) {
            throw new RuntimeException("Subscribe failed", e);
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
        } catch (Exception e) {
            throw new RuntimeException("Start failed", e);
        }
    }

    public void shutdown() {
        consumer.shutdown();
    }
}