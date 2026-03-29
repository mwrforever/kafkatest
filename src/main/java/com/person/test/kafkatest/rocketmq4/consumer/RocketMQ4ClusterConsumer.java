package com.person.test.kafkatest.rocketmq4.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;

import java.util.function.Consumer;

/**
 * RocketMQ 4.x 集群消费消费者
 *
 * <p><strong>核心原理：</strong>
 * 集群消费是 RocketMQ 默认的消费模式。
 * 同一个消费者组的消费者实例共同分担消费，一个消息只会被一个实例处理。
 *
 * <p><strong>消费模式：</strong>
 * 1. 集群消费（Clustering）：默认模式
 *    - 消息在消费者组内负载均衡
 *    - 每条消息只被一个消费者处理
 *    - 适合高可靠性场景
 *
 * 2. 广播消费（Broadcasting）：
 *    - 每条消息被所有消费者处理
 *    - 每个实例都能收到全量消息
 *    - 适合消息通知等场景
 *
 * <p><strong>集群消费特点：</strong>
 * - 消息负载均衡：同一组的消费者平均分担消息
 * - 水平扩展：增加消费者实例提高消费能力
 * - 容错性：单个实例故障不影响其他实例
 *
 * <p><strong>Rebalance 机制：</strong>
 * - 当消费者数量变化时触发 Rebalance
 * - 重新分配队列到各消费者
 * - Rebalance 期间可能短暂暂停消费
 *
 * <p><strong>与 Kafka 对比：</strong>
 * - Kafka：同一分区的消息只能被同一消费者组的某一个消费者消费
 * - RocketMQ：同一队列的消息只能被一个消费者消费，但队列概念不同
 *
 * @author MQ Learning
 */
public class RocketMQ4ClusterConsumer {

    private final DefaultMQPushConsumer consumer;
    private final String consumerGroup;

    /**
     * 创建集群消费者
     *
     * @param namesrvAddr  NameServer 地址
     * @param consumerGroup 消费者组名
     */
    public RocketMQ4ClusterConsumer(String namesrvAddr, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(namesrvAddr);
        // 设置消费线程数
        consumer.setConsumeThreadMin(20);
        consumer.setConsumeThreadMax(64);
        // 集群模式（默认）
        // 注意：RocketMQ Push Consumer 默认就是集群模式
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
            System.out.println("[CLUSTER] Subscribed: topic=" + topic);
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
                    System.err.println("[CLUSTER] Processing failed: " + e.getMessage());
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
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
            System.out.println("[CLUSTER] Consumer started: " + consumerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start", e);
        }
    }

    /**
     * 关闭消费者
     */
    public void shutdown() {
        consumer.shutdown();
        System.out.println("[CLUSTER] Consumer shutdown: " + consumerGroup);
    }

    /**
     * 获取消费者组名
     */
    public String getConsumerGroup() {
        return consumerGroup;
    }
}
