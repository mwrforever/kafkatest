package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.remoting.common.RemotingHelper;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * RocketMQ 4.x 同步消息生产者
 *
 * <p><strong>核心原理：</strong>
 * 同步发送是最基本的发送方式，发送线程阻塞等待 Broker 响应。
 * RocketMQ 的同步发送通过 DefaultMQProducer.send() 实现。
 *
 * <p><strong>发送模式：</strong>
 * 1. 同步发送：send() 阻塞等待 Broker 响应（可靠性高）
 * 2. 异步发送：sendAsync() 不阻塞，通过回调处理结果
 * 3. 单向发送：sendOneway() 不等待响应（极高吞吐，可能丢消息）
 *
 * <p><strong>生产环境调优：</strong>
 * - sendMsgTimeout: 发送超时时间，默认 3 秒
 * - retryTimesWhenSendFailed: 发送失败重试次数，默认 2
 * - maxMessageSize: 单条消息最大大小，默认 4MB
 * - vipChannelEnabled: 是否启用 VIP 通道（低版本兼容）
 *
 * <p><strong>消息流转：</strong>
 * Producer -> NameServer (获取 Broker 地址) -> Broker -> Consumer
 *
 * <p><strong>与 Kafka 同步发送对比：</strong>
 * - Kafka: 使用 Future.get() 阻塞等待
 * - RocketMQ: send() 方法本身就是同步的，直接返回 SendResult
 *
 * @author MQ Learning
 */
public class RocketMQ4SyncProducer {

    private final DefaultMQProducer producer;
    private final String producerGroup;

    /**
     * 创建同步生产者
     *
     * @param namesrvAddr NameServer 地址
     * @param producerGroup 生产者组名
     */
    public RocketMQ4SyncProducer(String namesrvAddr, String producerGroup) {
        this.producerGroup = producerGroup;
        this.producer = new DefaultMQProducer(producerGroup);
        // 设置 NameServer 地址
        producer.setNamesrvAddr(namesrvAddr);
        // 发送超时时间（毫秒）
        producer.setSendMsgTimeout(3000);
        // 发送失败重试次数
        producer.setRetryTimesWhenSendFailed(2);
        // 消息最大大小
        producer.setMaxMessageSize(4194304);
        // 启用 VIP 通道（与低版本兼容）
        producer.setVipChannelEnabled(false);

        start();
    }

    /**
     * 启动生产者
     */
    private void start() {
        try {
            producer.start();
            System.out.println("[ROCKETMQ] Sync Producer started: " + producerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start RocketMQ producer", e);
        }
    }

    /**
     * 发送同步消息
     *
     * <p><strong>参数说明：</strong>
     * @param topic  目标主题
     *               - RocketMQ 的 Topic 需要提前在 Broker 创建（或配置 autoCreateTopic=true）
     *               - Topic 是消息的逻辑分类
     * @param tags   消息标签，用于消息过滤
     *               - 可选，消费者可以按 Tag 过滤消息
     *               - 格式：tag1 || tag2 表示或关系
     * @param keys   消息键，用于消息检索
     *               - 可选，用于消费者快速定位消息
     *               - 建议使用业务唯一标识
     * @param body   消息体内容
     * @return SendResult 发送结果
     *
     * <p><strong>返回结果字段：</strong>
     * - SendStatus: SEND_OK（成功）/ FLUSH_DISK_TIMEOUT / FLUSH_SLAVE_TIMEOUT / SLAVE_NOT_AVAILABLE
     * - msgId: 消息唯一 ID
     * - offsetMsgId: 消息在 Broker 上的物理偏移量
     * - queueOffset: 队列偏移量
     * - transactionId: 事务 ID（仅事务消息）
     *
     * <p><strong>底层流程：</strong>
     * 1. 消息序列化
     * 2. 从 NameServer 获取 Topic 路由信息
     * 3. 选择 Queue（默认轮询）
     * 4. 发送消息到 Broker
     * 5. 等待 Broker 响应
     * 6. 返回发送结果
     */
    public SendResult send(String topic, String tags, String keys, String body) {
        try {
            Message message = new Message(
                topic,    // Topic
                tags,     // Tag
                keys,     // Keys
                body.getBytes(RemotingHelper.DEFAULT_CHARSET)  // Body
            );

            SendResult result = producer.send(message);

            System.out.printf("[ROCKETMQ] Send result: status=%s, msgId=%s, offset=%d%n",
                result.getSendStatus(),
                result.getMsgId(),
                result.getQueueOffset());

            return result;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send message", e);
        }
    }

    /**
     * 发送同步消息（简化版）
     *
     * @param topic 目标主题
     * @param body  消息体
     * @return SendResult 发送结果
     */
    public SendResult send(String topic, String body) {
        return send(topic, "*", "", body);
    }

    /**
     * 发送同步消息到指定队列
     *
     * @param topic     目标主题
     * @param tags      消息标签
     * @param body      消息体
     * @param queueId   队列 ID
     * @return SendResult 发送结果
     */
    public SendResult sendToQueue(String topic, String tags, String body, int queueId) {
        try {
            Message message = new Message(topic, tags, "", body.getBytes(RemotingHelper.DEFAULT_CHARSET));

            // 设置队列选择器
            SendResult result = producer.send(message, (mqs, msg, arg) -> {
                int queueIdArg = (int) arg;
                return mqs.get(queueIdArg);
            }, queueId);

            return result;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send message to queue", e);
        }
    }

    /**
     * 发送带延迟级别的消息
     *
     * @param topic       目标主题
     * @param body        消息体
     * @param delayLevel  延迟等级（1-18）
     *                    - 1: 1秒
     *                    - 2: 5秒
     *                    - 3: 10秒
     *                    - 4: 30秒
     *                    - 5: 1分钟
     *                    - 6: 2分钟
     *                    - 7: 3分钟
     *                    - 8: 4分钟
     *                    - 9: 5分钟
     *                    - 10: 6分钟
     *                    - 11: 7分钟
     *                    - 12: 8分钟
     *                    - 13: 9分钟
     *                    - 14: 10分钟
     *                    - 15: 20分钟
     *                    - 16: 30分钟
     *                    - 17: 1小时
     *                    - 18: 2小时
     * @return SendResult 发送结果
     */
    public SendResult sendWithDelay(String topic, String body, int delayLevel) {
        try {
            Message message = new Message(topic, "*", "", body.getBytes(RemotingHelper.DEFAULT_CHARSET));
            // 设置延迟级别
            message.setDelayTimeLevel(delayLevel);

            SendResult result = producer.send(message);
            System.out.printf("[ROCKETMQ] Delay message sent: topic=%s, delayLevel=%d, msgId=%s%n",
                topic, delayLevel, result.getMsgId());

            return result;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send delay message", e);
        }
    }

    /**
     * 发送带属性的消息
     *
     * @param topic   目标主题
     * @param tags    消息标签
     * @param keys    消息键
     * @param body    消息体
     * @param properties 额外属性
     * @return SendResult 发送结果
     */
    public SendResult sendWithProperties(String topic, String tags, String keys, String body,
                                        Map<String, String> properties) {
        try {
            Message message = new Message(topic, tags, keys, body.getBytes(RemotingHelper.DEFAULT_CHARSET));

            // 添加额外属性
            if (properties != null) {
                for (Map.Entry<String, String> entry : properties.entrySet()) {
                    message.putUserProperty(entry.getKey(), entry.getValue());
                }
            }

            return producer.send(message);
        } catch (Exception e) {
            throw new RuntimeException("Failed to send message with properties", e);
        }
    }

    /**
     * 批量发送消息
     *
     * @param topic  目标主题
     * @param msgs  消息列表
     * @return 发送结果列表
     */
    public java.util.List<SendResult> sendBatch(String topic, java.util.List<String> msgs) {
        try {
            java.util.List<Message> messages = new java.util.ArrayList<>();
            for (String body : msgs) {
                messages.add(new Message(topic, "*", "", body.getBytes(RemotingHelper.DEFAULT_CHARSET)));
            }

            java.util.List<SendResult> results = producer.send(messages);
            System.out.printf("[ROCKETMQ] Batch send: count=%d, success=%d%n",
                msgs.size(),
                results.stream().filter(r -> r.getSendStatus() == SendStatus.SEND_OK).count());

            return results;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send batch messages", e);
        }
    }

    /**
     * 关闭生产者
     */
    public void shutdown() {
        producer.shutdown();
        System.out.println("[ROCKETMQ] Sync Producer shutdown: " + producerGroup);
    }
}