package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Kafka 异步消息生产者
 *
 * <p><strong>核心原理：</strong>
 * 异步发送不会阻塞发送线程，消息发送后立即返回，通过回调函数处理发送结果。
 * 底层实现：send() 方法立即返回 ListenableFuture，在后台线程中完成实际发送，
 * 发送完成后调用 Callback.onCompletion() 通知结果。
 *
 * <p><strong>适用场景：</strong>
 * - 高吞吐量场景（不阻塞发送线程）
 * - 批量发送（可以等待一批后统一处理结果）
 * - 对延迟敏感的场景
 *
 * <p><strong>生产环境调优：</strong>
 * - linger.ms: 设置合适的等待时间让批次凑满，提升吞吐
 * - batch.size: 适当调大减少网络请求次数
 * - buffer.memory: 根据吞吐量调大缓冲区
 * - callback-executor: 配置独立的线程池处理回调，避免阻塞
 *
 * <p><strong>与同步发送对比：</strong>
 * - 同步：发送线程阻塞等待 ACK，适合可靠性要求高的场景
 * - 异步：不阻塞线程，通过回调处理结果，适合高吞吐场景
 *
 * @author MQ Learning
 */
public class KafkaAsyncProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    /**
     * 无参构造，使用默认配置
     */
    public KafkaAsyncProducer() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.ACKS_CONFIG, "all");
        configs.put(ProducerConfig.RETRIES_CONFIG, 3);
        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configs.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        // 异步发送建议配置 linger.ms 和 batch.size
        configs.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        configs.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);

        ProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(configs);
        this.kafkaTemplate = new KafkaTemplate<>(factory);
    }

    /**
     * 构造方法，允许指定 bootstrap-servers
     *
     * @param bootstrapServers Kafka Broker 地址
     */
    public KafkaAsyncProducer(String bootstrapServers) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.ACKS_CONFIG, "all");
        configs.put(ProducerConfig.RETRIES_CONFIG, 3);
        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configs.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        configs.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        configs.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);

        ProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(configs);
        this.kafkaTemplate = new KafkaTemplate<>(factory);
    }

    /**
     * 异步发送消息（带回调函数）
     *
     * <p><strong>底层流程：</strong>
     * 1. 调用 send() 立即返回 CompletableFuture
     * 2. Producer 后台线程完成序列化、分区、发送
     * 3. 收到 Broker ACK 后触发 Callback.onCompletion()
     * 4. 如果发送失败，exception 不为 null
     *
     * <p><strong>Callback 参数说明：</strong>
     * - onCompletion(RecordMetadata metadata, Exception exception)
     * - metadata: 发送成功时包含 topic/partition/offset/timestamp
     * - exception: 发送失败时包含异常信息，成功时为 null
     *
     * @param topic   目标主题
     * @param key     消息键
     * @param value   消息体
     * @param callback 发送完成回调函数
     * @return CompletableFuture<SendResult> 可用于监听发送结果
     */
    public CompletableFuture<SendResult<String, String>> sendAsync(String topic, String key, String value,
                                                                   Callback callback) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        return kafkaTemplate.send(record).whenComplete(
            (result, ex) -> callback.onCompletion(
                result != null ? result.getRecordMetadata() : null,
                ex instanceof Exception ? (Exception) ex : new Exception(ex)
            )
        );
    }

    /**
     * 异步发送消息（带 Lambda 回调）
     *
     * @param topic  目标主题
     * @param key    消息键
     * @param value  消息体
     * @param onSuccess 发送成功时的回调
     * @param onFailure 发送失败时的回调
     */
    public void sendAsync(String topic, String key, String value,
                          java.util.function.Consumer<RecordMetadata> onSuccess,
                          java.util.function.Consumer<Exception> onFailure) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        kafkaTemplate.send(record).whenComplete(
            (result, ex) -> {
                if (ex != null) {
                    if (onFailure != null) {
                        onFailure.accept(ex instanceof Exception ? (Exception) ex : new Exception(ex));
                    }
                } else {
                    if (onSuccess != null) {
                        onSuccess.accept(result.getRecordMetadata());
                    }
                }
            }
        );
    }

    /**
     * 异步发送消息（不带回调，返回 Future）
     *
     * @param topic 目标主题
     * @param key   消息键
     * @param value 消息体
     * @return CompletableFuture<SendResult>
     */
    public CompletableFuture<SendResult<String, String>> sendAsync(String topic, String key, String value) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        return kafkaTemplate.send(record);
    }

    /**
     * 异步发送消息并等待结果（伪异步，实际上是等待 Future 完成）
     *
     * <p>注意：这是异步发送的变体，实际上是通过 get() 等待 Future 完成
     * 适用于想在异步发送基础上添加超时控制的场景
     *
     * @param topic     目标主题
     * @param key       消息键
     * @param value     消息体
     * @param timeoutMs 超时时间（毫秒）
     * @return SendResult 发送结果
     * @throws ExecutionException   发送失败
     * @throws InterruptedException 线程中断
     */
    public SendResult<String, String> sendAsyncWithTimeout(String topic, String key, String value,
                                                            long timeoutMs)
            throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        return kafkaTemplate.send(record).get(timeoutMs, TimeUnit.MILLISECONDS);
    }

    /**
     * 批量异步发送
     *
     * <p>适用于需要发送多条消息的场景，可以提高吞吐量
     *
     * @param topic      目标主题
     * @param messages   消息列表，每项为 key:value 格式
     * @param onComplete 所有消息发送完成后的回调
     */
    public void sendBatch(String topic, java.util.List<String> messages,
                          Runnable onComplete) {
        CountDownLatch latch = new CountDownLatch(messages.size());

        for (String msg : messages) {
            String[] parts = msg.split(":", 2);
            String key = parts[0];
            String value = parts.length > 1 ? parts[1] : "";

            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
            kafkaTemplate.send(record).whenComplete(
                (result, ex) -> latch.countDown()
            );
        }

        // 注意：这里不等待完成，异步进行
        if (onComplete != null) {
            new Thread(() -> {
                try {
                    latch.await();
                    onComplete.run();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }).start();
        }
    }

    /**
     * 关闭生产者，释放资源
     */
    public void close() {
        kafkaTemplate.destroy();
    }
}
