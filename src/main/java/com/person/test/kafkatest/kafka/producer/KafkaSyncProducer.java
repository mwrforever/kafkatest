package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Kafka 同步消息生产者
 *
 * <p><strong>核心原理：</strong>
 * 同步发送是最基本的发送方式，发送线程会阻塞等待 Broker ACK 后才返回。
 * 底层实现：KafkaProducer.send() 返回 Future，通过 future.get() 阻塞等待结果。
 * 这种方式简单可靠，但会阻塞发送线程，适合对可靠性要求高的场景。
 *
 * <p><strong>生产环境调优：</strong>
 * - acks=all: 确保所有 ISR 副本都收到消息，最高可靠性但延迟高
 * - retries=3: 发送失败自动重试，应对临时网络抖动
 * - enable.idempotence=true: 开启幂等性，防止重试导致消息重复
 * - max.in.flight.requests.per.connection=5: 限制单连接未确认请求数
 *
 * <p><strong>消息流转全流程：</strong>
 * 1. Producer 线程调用 send() 方法
 * 2. 序列化 key/value 为字节数组
 * 3. 通过 Partitioner 计算目标分区（默认 murmur2 哈希）
 * 4. 将消息追加到 RecordAccumulator（缓冲区）
 * 5. Sender 线程从缓冲区取 batch 发送到 Broker
 * 6. Broker 写入后返回 ACK（由 acks 参数控制）
 * 7. future.get() 唤醒等待线程返回结果
 *
 * @author MQ Learning
 */
public class KafkaSyncProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    /**
     * 无参构造，使用默认配置（从 application.yml 读取 bootstrap-servers）
     */
    public KafkaSyncProducer() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.ACKS_CONFIG, "all");
        configs.put(ProducerConfig.RETRIES_CONFIG, 3);
        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configs.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        ProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(configs);
        this.kafkaTemplate = new KafkaTemplate<>(factory);
    }

    /**
     * 构造方法，允许指定 bootstrap-servers
     *
     * @param bootstrapServers Kafka Broker 地址，格式：host:port
     */
    public KafkaSyncProducer(String bootstrapServers) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.ACKS_CONFIG, "all");
        configs.put(ProducerConfig.RETRIES_CONFIG, 3);
        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configs.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        ProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(configs);
        this.kafkaTemplate = new KafkaTemplate<>(factory);
    }

    /**
     * 同步发送消息
     *
     * <p><strong>底层流程：</strong>
     * 1. 序列化 key/value 为字节数组
     * 2. 通过 Partitioner 计算目标分区（默认 murmur2 哈希）
     * 3. 将消息追加到 Producer 缓冲区（RecordAccumulator）
     * 4. Sender 线程从缓冲区取 batch 发送到 Broker
     * 5. Broker 写入后返回 ACK（由 acks 参数控制）
     * 6. future.get() 唤醒等待线程返回结果
     *
     * <p><strong>生产调优参数：</strong>
     * - batch.size: 单批次大小，默认 16KB
     * - linger.ms: 等待凑满批次的时间，默认 0，建议 5-10ms
     * - buffer.memory: 缓冲区总大小，默认 32MB
     *
     * @param topic 目标主题名称
     *              - Kafka Topic 可通过 auto.create.topics.enable=true 自动创建
     *              - 生产环境建议提前创建 Topic 并设置合适的分区数和副本数
     * @param key   消息键，用于分区路由
     *              - 相同 key 的消息会被发送到同一分区
     *              - 可为 null，Kafka 会生成随机 key
     * @param value 消息体内容
     * @return SendResult 发送结果，包含元数据
     * @throws ExecutionException   发送失败时抛出
     * @throws InterruptedException 线程中断时抛出
     */
    public SendResult<String, String> sendSync(String topic, String key, String value)
            throws ExecutionException, InterruptedException {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        return kafkaTemplate.send(record).get();
    }

    /**
     * 同步发送消息（带头信息）
     *
     * @param topic   目标主题
     * @param key     消息键
     * @param value   消息体
     * @param headers 附加头信息，用于传递元数据
     * @return SendResult 发送结果
     * @throws ExecutionException   发送失败
     * @throws InterruptedException 线程中断
     */
    public SendResult<String, String> sendWithHeaders(String topic, String key, String value,
                                                        Iterable<Header> headers)
            throws ExecutionException, InterruptedException {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, key, value, headers);
        return kafkaTemplate.send(record).get();
    }

    /**
     * 同步发送消息到指定分区
     *
     * @param topic     目标主题
     * @param partition 指定分区号
     * @param key       消息键
     * @param value     消息体
     * @return SendResult 发送结果
     * @throws ExecutionException   发送失败
     * @throws InterruptedException 线程中断
     */
    public SendResult<String, String> sendToPartition(String topic, int partition, String key, String value)
            throws ExecutionException, InterruptedException {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, partition, key, value);
        return kafkaTemplate.send(record).get();
    }

    /**
     * 关闭生产者，释放资源
     */
    public void close() {
        kafkaTemplate.destroy();
    }
}
