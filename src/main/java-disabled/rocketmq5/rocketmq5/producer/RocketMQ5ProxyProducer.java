package com.person.test.kafkatest.rocketmq5.producer;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;

/**
 * RocketMQ 5.x Proxy Producer
 *
 * <p><strong>核心原理：</strong>
 * RocketMQ 5.x 引入了 Proxy 架构，客户端通过 gRPC 协议与 Proxy 通信。
 * Proxy 负责处理协议转换、路由等功能，简化客户端实现。
 *
 * <p><strong>5.x vs 4.x 区别：</strong>
 * - 4.x: 使用自定义 Remoting 协议，直接与 Broker 通信
 * - 5.x: 使用 gRPC 协议，通过 Proxy 代理
 * - 5.x: 部署更复杂，但协议更标准
 *
 * <p><strong>配置变化：</strong>
 * - namesrv-addr -> proxy-addr
 * - 需要配置 credentials (access-key, secret-key)
 *
 * @author MQ Learning
 */
public class RocketMQ5ProxyProducer {

    private final DefaultMQProducer producer;
    private final String producerGroup;

    public RocketMQ5ProxyProducer(String proxyAddr, String producerGroup, String accessKey, String secretKey) {
        this.producerGroup = producerGroup;
        this.producer = new DefaultMQProducer(producerGroup);
        // 5.x 使用 proxy 地址
        producer.setNamesrvAddr(proxyAddr);
        producer.setSendMsgTimeout(3000);

        start();
    }

    public SendResult send(String topic, String body) {
        try {
            Message message = new Message(topic, "*", "", body.getBytes());
            return producer.send(message);
        } catch (Exception e) {
            throw new RuntimeException("Send failed", e);
        }
    }

    public SendResult send(String topic, String tags, String keys, String body) {
        try {
            Message message = new Message(topic, tags, keys, body.getBytes());
            return producer.send(message);
        } catch (Exception e) {
            throw new RuntimeException("Send failed", e);
        }
    }

    public void shutdown() {
        producer.shutdown();
    }
}