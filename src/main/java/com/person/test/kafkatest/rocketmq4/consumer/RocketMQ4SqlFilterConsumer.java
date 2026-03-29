package com.person.test.kafkatest.rocketmq4.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * RocketMQ 4.x SQL92 过滤消费者
 *
 * <p><strong>核心原理：</strong>
 * SQL92 过滤是 RocketMQ 提供的强大消息过滤机制。
 * 可以在消息属性（User Properties）上执行 SQL 条件过滤。
 *
 * <p><strong>SQL92 表达式支持：</strong>
 * - 比较：=, !=, <, <=, >, >=
 * - 逻辑：AND, OR, NOT
 * - 范围：IN, BETWEEN
 * - 空值：IS NULL, IS NOT NULL
 * - 模糊：LIKE（有限支持）
 *
 * <p><strong>使用场景：</strong>
 * 1. 属性过滤：根据消息属性值过滤
 * 2. 范围查询：age > 18 AND age < 65
 * 3. 枚举过滤：type IN ('A', 'B', 'C')
 *
 * <p><strong>配置要求：</strong>
 * - Broker 需要开启 SQL92 过滤：enableFilterProperty=true
 *
 * @author MQ Learning
 */
public class RocketMQ4SqlFilterConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;

    public RocketMQ4SqlFilterConsumer(String namesrvAddr, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(namesrvAddr);
        consumer.setConsumeThreadMin(20);
        consumer.setConsumeThreadMax(64);
    }

    /**
     * 订阅主题并指定 SQL 过滤表达式
     *
     * @param topic       主题名
     * @param sqlExpression SQL92 表达式
     *                      - "age > 18"
     *                      - "type = 'VIP'"
     *                      - "color IN ('red', 'blue')"
     */
    public void subscribe(String topic, String sqlExpression) {
        try {
            // SQL 过滤需要在 broker 配置 enableFilterProperty=true
            // 对于 SQL 过滤，tag expression 设置为 * 即可
            consumer.subscribe(topic, "*", sqlExpression);
            System.out.println("[SQL] Subscribed: topic=" + topic + ", sql=" + sqlExpression);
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
            System.out.println("[SQL] Consumer started: " + consumerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start", e);
        }
    }

    public void shutdown() {
        consumer.shutdown();
    }
}
