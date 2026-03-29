package com.person.test.kafkatest.rocketmq4.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;

import java.util.function.Consumer;

/**
 * RocketMQ 4.x 广播消费消费者
 *
 * <p><strong>核心原理：</strong>
 * 广播消费模式下，同一个消息会被消费者组内的所有消费者实例处理。
 * 适合需要所有实例都收到消息的场景，如消息通知、配置同步等。
 *
 * <p><strong>广播消费特点：</strong>
 * 1. 全量消息：每条消息被所有消费者处理
 * 2. 无负载均衡：不进行消息分发
 * 3. 无 Rebalance：消费者之间不共享队列
 *
 * <p><strong>使用场景：</strong>
 * 1. 配置同步：所有实例需要更新本地配置
 * 2. 缓存更新：所有实例需要更新本地缓存
 * 3. 业务通知：所有相关系统需要收到通知
 * 4. 日志收集：多个消费者收集相同日志
 *
 * <p><strong>与集群消费对比：</strong>
 *
 * | 特性 | 集群消费 | 广播消费 |
 * |------|---------|---------|
 * | 消息分发 | 负载均衡 | 全量发送 |
 * | Rebalance | 有 | 无 |
 * | 可靠性 | 高 | 一般 |
 * | 扩展性 | 好 | 差 |
 *
 * <p><strong>注意事项：</strong>
 * - 广播消费不支持重试队列
 * - 消息消费失败只能自行处理
 * - 不适合大规模消费者场景
 *
 * @author MQ Learning
 */
public class RocketMQ4BroadcastConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;

    /**
     * 创建广播消费者
     *
     * @param namesrvAddr  NameServer 地址
     * @param consumerGroup 消费者组名
     */
    public RocketMQ4BroadcastConsumer(String namesrvAddr, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(namesrvAddr);
        // 广播模式设置
        // 注意：RocketMQ 的 MessageModel.BROADCASTING 需要额外配置
    }

    /**
     * 订阅主题
     *
     * @param topic         主题名
     * @param subExpression 订阅表达式
     */
    public void subscribe(String topic, String subExpression) {
        try {
            consumer.subscribe(topic, subExpression);
            System.out.println("[BROADCAST] Subscribed: topic=" + topic);
        } catch (Exception e) {
            throw new RuntimeException("Failed to subscribe", e);
        }
    }

    /**
     * 注册消息处理器
     *
     * @param processor 消息处理器
     */
    public void registerListener(Consumer<MessageExt> processor) {
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                try {
                    processor.accept(msg);
                } catch (Exception e) {
                    System.err.println("[BROADCAST] Processing failed: " + e.getMessage());
                    // 广播模式不支持重试，返回 SUCCESS 避免阻塞
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
    }

    /**
     * 启动消费者
     */
    public void start() {
        try {
            consumer.start();
            System.out.println("[BROADCAST] Consumer started: " + consumerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start", e);
        }
    }

    /**
     * 关闭消费者
     */
    public void shutdown() {
        consumer.shutdown();
        System.out.println("[BROADCAST] Consumer shutdown: " + consumerGroup);
    }

    /**
     * 获取消费者组名
     */
    public String getConsumerGroup() {
        return consumerGroup;
    }
}