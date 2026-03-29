package com.person.test.kafkatest.rocketmq5.consumer;

import org.apache.rocketmq.client.api.ClientConfiguration;
import org.apache.rocketmq.client.api.ClientException;
import org.apache.rocketmq.client.api.Consumer;
import org.apache.rocketmq.client.api.DeadLetterAction;
import org.apache.rocketmq.client.api.FilterExpression;
import org.apache.rocketmq.client.api.MessageView;
import org.apache.rocketmq.client.api.RocketMQException;
import org.apache.rocketmq.client.api.SessionCredentials;
import org.apache.rocketmq.client.api.SubscriptionExpression;

import java.time.Duration;
import java.util.Collections;
import java.util.function.Consumer;

/**
 * RocketMQ 5.x 轨迹追踪消费者
 *
 * <p><strong>核心原理：</strong>
 * 5.x 版本使用 Proxy 架构，客户端通过 gRPC 与 Proxy 通信。
 * Proxy 负责轨迹追踪、消息推送等高级功能。
 *
 * <p><strong>轨迹追踪功能：</strong>
 * 5.x 的轨迹追踪由 Proxy 自动完成，无需手动配置。
 * 消息从生产到消费的完整链路都会被记录。
 *
 * @author MQ Learning
 */
public class RocketMQ5TracingConsumer {

    private final Consumer consumer;
    private final String consumerGroup;

    public RocketMQ5TracingConsumer(String proxyAddr, String consumerGroup) {
        this.consumerGroup = consumerGroup;

        ClientConfiguration config = ClientConfiguration.builder()
            .setProxyAddress(proxyAddr)
            .build();

        this.consumer = Consumer.newConsumer(config)
            .setConsumerGroup(consumerGroup)
            .setSubscriptions(Collections.singletonList(
                SubscriptionExpression.sub("TopicTest", FilterExpression.SUB_ALL)))
            .setBlockingPolicy(blockingPolicy -> blockingPolicy.setMaxAttempts(3))
            .build();
    }

    public void subscribe(String topic, String expression) {
        try {
            consumer.subscribe(topic, FilterExpression.of(expression));
        } catch (ClientException e) {
            throw new RuntimeException("Failed to subscribe topic", e);
        }
    }

    public void receiveAndProcess(Consumer<MessageView> processor) {
        try {
            while (true) {
                java.util.List<MessageView> messages = consumer.receive(16, Duration.ofSeconds(1));
                for (MessageView msg : messages) {
                    // 追踪消息信息
                    System.out.printf("[TRACE] msgId=%s, topic=%s, tags=%s%n",
                        msg.getMsgId(), msg.getTopic(), msg.getTags());
                    processor.accept(msg);
                }
                // 确认消息
                consumer.ack(msg -> {
                });
            }
        } catch (RocketMQException e) {
            System.err.println("Receive failed: " + e.getMessage());
        }
    }

    public void start() {
        try {
            consumer.start();
            System.out.println("[ROCKETMQ5] Tracing Consumer started: " + consumerGroup);
        } catch (ClientException e) {
            throw new RuntimeException("Failed to start RocketMQ consumer", e);
        }
    }

    public void shutdown() {
        consumer.close();
        System.out.println("[ROCKETMQ5] Tracing Consumer shutdown: " + consumerGroup);
    }
}
