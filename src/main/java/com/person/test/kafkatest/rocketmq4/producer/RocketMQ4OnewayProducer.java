package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.common.RemotingHelper;

/**
 * RocketMQ 4.x 单向发送生产者
 *
 * <p><strong>核心原理：</strong>
 * 单向发送（Oneway）不等待 Broker 响应，发送后立即返回。
 * 适用于对可靠性要求不高，但追求极致吞吐量的场景。
 *
 * <p><strong>单向发送特点：</strong>
 * - 非阻塞：发送后立即返回，不等待任何响应
 * - 极高吞吐：适合日志收集、监控数据等场景
 * - 可能丢消息：没有任何确认机制
 * - 无回调：无成功/失败通知
 *
 * <p><strong>与 Kafka 对比：</strong>
 * - Kafka: 发送后不等待 ACK（acks=0）
 * - RocketMQ: sendOneway() 方法
 *
 * <p><strong>使用场景：</strong>
 * 1. 日志收集：不关心是否送达，允许丢消息
 * 2. 监控数据：大量高频监控指标
 * 3. 实时统计：允许少量误差的统计场景
 *
 * <p><strong>注意事项：</strong>
 * - 绝对不能用于重要消息
 * - 需要配合其他机制保证可靠性（如定期同步）
 * - 不支持事务消息
 *
 * @author MQ Learning
 */
public class RocketMQ4OnewayProducer {

    private final DefaultMQProducer producer;
    private final String producerGroup;

    /**
     * 创建单向发送生产者
     *
     * @param namesrvAddr   NameServer 地址
     * @param producerGroup 生产者组名
     */
    public RocketMQ4OnewayProducer(String namesrvAddr, String producerGroup) {
        this.producerGroup = producerGroup;
        this.producer = new DefaultMQProducer(producerGroup);
        producer.setNamesrvAddr(namesrvAddr);
        producer.setSendMsgTimeout(3000);
        producer.setMaxMessageSize(4194304);
        producer.setVipChannelEnabled(false);

        start();
    }

    private void start() {
        try {
            producer.start();
            System.out.println("[ROCKETMQ] Oneway Producer started: " + producerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start RocketMQ producer", e);
        }
    }

    /**
     * 单向发送消息
     *
     * <p><strong>特点：</strong>
     * - 不等待 Broker 响应
     * - 不返回任何结果
     * - 可能丢消息
     *
     * @param topic 目标主题
     * @param tags  消息标签
     * @param keys  消息键
     * @param body  消息体
     */
    public void sendOneway(String topic, String tags, String keys, String body) {
        try {
            Message message = new Message(topic, tags, keys, body.getBytes(RemotingHelper.DEFAULT_CHARSET));
            // 单向发送，不等待响应
            producer.sendOneway(message);
            System.out.println("[ROCKETMQ] Oneway send: topic=" + topic + ", tags=" + tags);
        } catch (Exception e) {
            // 单向发送理论上不应该抛异常，但如果抛出，可能是网络问题
            System.err.println("[ROCKETMQ] Oneway send error: " + e.getMessage());
        }
    }

    /**
     * 单向发送消息（简化版）
     */
    public void sendOneway(String topic, String body) {
        sendOneway(topic, "*", "", body);
    }

    /**
     * 批量单向发送
     *
     * <p>批量发送多条单向消息
     *
     * @param topic   目标主题
     * @param messages 消息列表
     */
    public void sendBatchOneway(String topic, java.util.List<String> messages) {
        for (String body : messages) {
            sendOneway(topic, "*", "", body);
        }
        System.out.println("[ROCKETMQ] Batch oneway send: topic=" + topic + ", count=" + messages.size());
    }

    /**
     * 单向发送高吞吐消息
     *
     * <p>适用于日志收集等高吞吐场景
     *
     * @param topicPrefix 主题前缀
     * @param messageCount 消息数量
     * @param messageSize 每条消息大小（字节）
     */
    public void sendHighThroughput(String topicPrefix, int messageCount, int messageSize) {
        String body = new String(new byte[messageSize]);
        long startTime = System.currentTimeMillis();

        for (int i = 0; i < messageCount; i++) {
            String topic = topicPrefix + "-" + (i % 10);
            sendOneway(topic, "*", "key-" + i, body);

            if (i > 0 && i % 10000 == 0) {
                long elapsed = System.currentTimeMillis() - startTime;
                System.out.printf("[ROCKETMQ] Oneway throughput: %d messages in %d ms (%.2f msg/s)%n",
                    i, elapsed, i * 1000.0 / elapsed);
            }
        }

        long totalElapsed = System.currentTimeMillis() - startTime;
        System.out.printf("[ROCKETMQ] Total: %d messages in %d ms (%.2f msg/s)%n",
            messageCount, totalElapsed, messageCount * 1000.0 / totalElapsed);
    }

    /**
     * 关闭生产者
     */
    public void shutdown() {
        producer.shutdown();
        System.out.println("[ROCKETMQ] Oneway Producer shutdown: " + producerGroup);
    }
}
