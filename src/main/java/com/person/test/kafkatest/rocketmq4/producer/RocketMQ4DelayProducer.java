package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;

/**
 * RocketMQ 4.x 延迟消息生产者
 *
 * <p><strong>核心原理：</strong>
 * 延迟消息是指定时投递的消息。生产者发送消息时设置延迟级别，
 * Broker 收到消息后先存储，等延迟时间到达后才投递给消费者。
 *
 * <p><strong>延迟等级说明：</strong>
 * RocketMQ 延迟消息有 18 个等级（1-18），不支持任意时间：
 *
 * | 等级 | 延迟时间 |
 * |------|---------|
 * | 1   | 1秒     |
 * | 2   | 5秒     |
 * | 3   | 10秒    |
 * | 4   | 30秒    |
 * | 5   | 1分钟   |
 * | 6   | 2分钟   |
 * | 7   | 3分钟   |
 * | 8   | 4分钟   |
 * | 9   | 5分钟   |
 * | 10  | 6分钟   |
 * | 11  | 7分钟   |
 * | 12  | 8分钟   |
 * | 13  | 9分钟   |
 * | 14  | 10分钟  |
 * | 15  | 20分钟  |
 * | 16  | 30分钟  |
 * | 17  | 1小时   |
 * | 18  | 2小时   |
 *
 * <p><strong>实现机制：</strong>
 * 1. 延迟消息存储在特殊的 SCHEDULE_TOPIC_XXX 主题
 * 2. Broker 内部定时任务扫描到达延迟时间的消息
 * 3. 将消息投放到原始目标队列
 *
 * <p><strong>与 Kafka 对比：</strong>
 * - Kafka: 不支持延迟消息，需要借助外部系统（如定时任务）
 * - RocketMQ: 原生支持延迟消息，通过 delayTimeLevel 设置
 *
 * <p><strong>使用场景：</strong>
 * 1. 订单超时取消：下单后 N 分钟未支付自动取消
 * 2. 消息重试：失败消息延迟后重试
 * 3. 定时任务：定时触发业务操作
 * 4. 限流：延迟处理平滑流量
 *
 * <p><strong>注意事项：</strong>
 * - 延迟精度受限于固定延迟等级，不支持任意时间
 * - 延迟消息会影响 Broker 存储，需要合理规划
 * - 生产者不能设置任意延迟时间
 *
 * @author MQ Learning
 */
public class RocketMQ4DelayProducer {

    private final DefaultMQProducer producer;
    private final String producerGroup;

    /**
     * 创建延迟消息生产者
     *
     * @param namesrvAddr   NameServer 地址
     * @param producerGroup 生产者组名
     */
    public RocketMQ4DelayProducer(String namesrvAddr, String producerGroup) {
        this.producerGroup = producerGroup;
        this.producer = new DefaultMQProducer(producerGroup);
        producer.setNamesrvAddr(namesrvAddr);
        producer.setSendMsgTimeout(3000);
        producer.setMaxMessageSize(4194304);

        start();
    }

    private void start() {
        try {
            producer.start();
            System.out.println("[ROCKETMQ] Delay Producer started: " + producerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start Delay producer", e);
        }
    }

    /**
     * 发送延迟消息
     *
     * <p><strong>参数说明：</strong>
     * @param topic      目标主题
     * @param body       消息体
     * @param delayLevel 延迟等级（1-18）
     * @return SendResult 发送结果
     *
     * <p><strong>延迟等级参考：</strong>
     * - delayLevel=1: 1秒后投递
     * - delayLevel=2: 5秒后投递
     * - delayLevel=3: 10秒后投递
     * - delayLevel=4: 30秒后投递
     * - delayLevel=5: 1分钟后投递
     * - delayLevel=15: 20分钟后投递
     * - delayLevel=18: 2小时后投递
     */
    public SendResult sendDelay(String topic, String body, int delayLevel) {
        try {
            if (delayLevel < 1 || delayLevel > 18) {
                throw new IllegalArgumentException("Delay level must be between 1 and 18");
            }

            Message message = new Message(topic, "*", "", body.getBytes());
            // 设置延迟级别
            message.setDelayTimeLevel(delayLevel);

            SendResult result = producer.send(message);

            System.out.printf("[ROCKETMQ] Delay message sent: topic=%s, delayLevel=%d (%s), msgId=%s%n",
                topic, delayLevel, getDelayDescription(delayLevel), result.getMsgId());

            return result;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send delay message", e);
        }
    }

    /**
     * 发送延迟消息（带 tag 和 key）
     */
    public SendResult sendDelay(String topic, String tags, String keys, String body, int delayLevel) {
        try {
            Message message = new Message(topic, tags, keys, body.getBytes());
            message.setDelayTimeLevel(delayLevel);

            return producer.send(message);
        } catch (Exception e) {
            throw new RuntimeException("Failed to send delay message", e);
        }
    }

    /**
     * 发送延迟消息（简化版，默认 5 秒延迟）
     */
    public SendResult sendDelay5s(String topic, String body) {
        return sendDelay(topic, body, 2); // 5 秒
    }

    /**
     * 发送延迟消息（30 秒延迟）
     */
    public SendResult sendDelay30s(String topic, String body) {
        return sendDelay(topic, body, 4); // 30 秒
    }

    /**
     * 发送延迟消息（1 分钟延迟）
     */
    public SendResult sendDelay1m(String topic, String body) {
        return sendDelay(topic, body, 5); // 1 分钟
    }

    /**
     * 发送延迟消息（5 分钟延迟）
     */
    public SendResult sendDelay5m(String topic, String body) {
        return sendDelay(topic, body, 9); // 5 分钟
    }

    /**
     * 批量发送延迟消息
     *
     * @param topic      目标主题
     * @param messages   消息列表
     * @param delayLevel 延迟等级
     * @return 发送结果列表
     */
    public java.util.List<SendResult> sendBatchDelay(String topic, java.util.List<String> messages, int delayLevel) {
        java.util.List<SendResult> results = new java.util.ArrayList<>();

        for (String body : messages) {
            results.add(sendDelay(topic, body, delayLevel));
        }

        System.out.printf("[ROCKETMQ] Batch delay send: topic=%s, count=%d, delayLevel=%d%n",
            topic, messages.size(), delayLevel);

        return results;
    }

    /**
     * 获取延迟等级描述
     */
    private String getDelayDescription(int delayLevel) {
        switch (delayLevel) {
            case 1: return "1秒";
            case 2: return "5秒";
            case 3: return "10秒";
            case 4: return "30秒";
            case 5: return "1分钟";
            case 6: return "2分钟";
            case 7: return "3分钟";
            case 8: return "4分钟";
            case 9: return "5分钟";
            case 10: return "6分钟";
            case 11: return "7分钟";
            case 12: return "8分钟";
            case 13: return "9分钟";
            case 14: return "10分钟";
            case 15: return "20分钟";
            case 16: return "30分钟";
            case 17: return "1小时";
            case 18: return "2小时";
            default: return "未知";
        }
    }

    /**
     * 关闭生产者
     */
    public void shutdown() {
        producer.shutdown();
        System.out.println("[ROCKETMQ] Delay Producer shutdown: " + producerGroup);
    }
}