package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageBatch;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * RocketMQ 4.x 批量消息生产者
 *
 * <p><strong>核心原理：</strong>
 * 批量发送将多条消息打包成一次网络请求，减少网络开销，提升吞吐量。
 * RocketMQ 批量发送的消息必须发送到同一队列。
 *
 * <p><strong>批量发送 vs 单条发送：</strong>
 * - 单条发送：每条消息一次网络往返
 * - 批量发送：多条消息一次网络往返，显著减少网络开销
 * - 适合场景：大量小消息的高吞吐场景
 *
 * <p><strong>实现方式：</strong>
 * 1. 使用 MessageBatch 将多条消息打包
 * 2. 批量消息在 Broker 端仍然分开存储
 * 3. 消费者按普通消息消费
 *
 * <p><strong>生产环境调优：</strong>
 * - batchSize: 批量大小（消息数量）
 * - maxMessageSize: 批量总大小限制
 * - linger.ms: 等待凑满批次的时间
 *
 * <p><strong>与 Kafka 批量发送对比：</strong>
 * - Kafka: 使用 producer.sendRecords() 批量发送
 * - RocketMQ: 使用 MessageBatch 或 List 批量发送
 *
 * @author MQ Learning
 */
public class RocketMQ4BatchProducer {

    private final DefaultMQProducer producer;
    private final String producerGroup;

    /**
     * 创建批量消息生产者
     *
     * @param namesrvAddr   NameServer 地址
     * @param producerGroup 生产者组名
     */
    public RocketMQ4BatchProducer(String namesrvAddr, String producerGroup) {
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
            System.out.println("[ROCKETMQ] Batch Producer started: " + producerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start Batch producer", e);
        }
    }

    /**
     * 批量发送消息（列表方式）
     *
     * <p>将多条消息一次性发送，减少网络开销
     *
     * @param topic    目标主题
     * @param messages 消息列表
     * @return 发送结果列表
     */
    public List<SendResult> sendBatch(String topic, List<String> messages) {
        try {
            List<Message> messageList = new ArrayList<>();

            for (String body : messages) {
                Message message = new Message(topic, "*", "", body.getBytes(StandardCharsets.UTF_8));
                messageList.add(message);
            }

            SendResult[] results = producer.send(messageList);

            List<SendResult> resultList = new ArrayList<>();
            for (SendResult result : results) {
                resultList.add(result);
            }

            System.out.printf("[ROCKETMQ] Batch send: topic=%s, count=%d, success=%d%n",
                topic, messages.size(), resultList.size());

            return resultList;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send batch messages", e);
        }
    }

    /**
     * 批量发送消息（带 tag）
     *
     * @param topic    目标主题
     * @param tag      消息标签
     * @param messages 消息列表
     * @return 发送结果列表
     */
    public List<SendResult> sendBatch(String topic, String tag, List<String> messages) {
        try {
            List<Message> messageList = new ArrayList<>();

            for (String body : messages) {
                Message message = new Message(topic, tag, "", body.getBytes(StandardCharsets.UTF_8));
                messageList.add(message);
            }

            SendResult[] results = producer.send(messageList);

            List<SendResult> resultList = new ArrayList<>();
            for (SendResult result : results) {
                resultList.add(result);
            }

            return resultList;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send batch messages with tag", e);
        }
    }

    /**
     * 批量发送消息（带 key）
     *
     * @param topic    目标主题
     * @param messages 消息列表，每项格式：key:body
     * @return 发送结果列表
     */
    public List<SendResult> sendBatchWithKeys(String topic, List<String> messages) {
        try {
            List<Message> messageList = new ArrayList<>();

            for (String msg : messages) {
                String[] parts = msg.split(":", 2);
                String key = parts[0];
                String body = parts.length > 1 ? parts[1] : "";

                Message message = new Message(topic, "*", key, body.getBytes(StandardCharsets.UTF_8));
                messageList.add(message);
            }

            SendResult[] results = producer.send(messageList);

            List<SendResult> resultList = new ArrayList<>();
            for (SendResult result : results) {
                resultList.add(result);
            }

            return resultList;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send batch messages with keys", e);
        }
    }

    /**
     * 分批发送大量消息
     *
     * <p>当消息量很大时，分批发送避免超过批量限制
     *
     * @param topic     目标主题
     * @param messages  所有消息列表
     * @param batchSize 每批数量
     * @return 总发送数量
     */
    public int sendBatches(String topic, List<String> messages, int batchSize) {
        int totalSent = 0;

        for (int i = 0; i < messages.size(); i += batchSize) {
            int end = Math.min(i + batchSize, messages.size());
            List<String> batch = messages.subList(i, end);

            try {
                sendBatch(topic, batch);
                totalSent += batch.size();
            } catch (Exception e) {
                System.err.printf("[ROCKETMQ] Batch send failed: %s%n", e.getMessage());
            }
        }

        System.out.printf("[ROCKETMQ] Total batch sent: topic=%s, total=%d%n", topic, totalSent);
        return totalSent;
    }

    /**
     * 关闭生产者
     */
    public void shutdown() {
        producer.shutdown();
        System.out.println("[ROCKETMQ] Batch Producer shutdown: " + producerGroup);
    }
}
