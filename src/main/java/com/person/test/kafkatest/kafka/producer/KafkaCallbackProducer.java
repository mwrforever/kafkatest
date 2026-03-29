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
import java.util.concurrent.atomic.AtomicReference;

/**
 * Kafka 消息发送回调函数演示
 *
 * <p><strong>核心原理：</strong>
 * Callback 是 Kafka 提供的一种异步通知机制，在消息发送完成后回调通知结果。
 * ProducerRecord 被发送后，无论成功或失败，都会调用 Callback.onCompletion()。
 *
 * <p><strong>Callback 接口说明：</strong>
 * {@code void onCompletion(RecordMetadata metadata, Exception exception)}
 * - metadata: 发送成功时，包含 topic/partition/offset/timestamp
 * - exception: 发送失败时，包含异常信息；成功时为 null
 *
 * <p><strong>常见用法：</strong>
 * 1. 记录发送日志（成功/失败）
 * 2. 收集发送结果统计
 * 3. 处理发送失败（重试、告警、记录到DB）
 * 4. 协调多消息发送（使用 CountDownLatch）
 *
 * <p><strong>注意事项：</strong>
 * - Callback 在 Producer IO 线程中执行，不要做耗时操作
 * - 如果需要做耗时操作，使用单独的线程池
 * - Callback 顺序不保证（乱序回调）
 * - 发送失败时不要在 Callback 中重试发送（可能导致死循环）
 *
 * @author MQ Learning
 */
public class KafkaCallbackProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaCallbackProducer(String bootstrapServers) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.ACKS_CONFIG, "all");
        configs.put(ProducerConfig.RETRIES_CONFIG, 3);
        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        ProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(configs);
        this.kafkaTemplate = new KafkaTemplate<>(factory);
    }

    /**
     * 使用 Kafka 原生 Callback 发送消息
     *
     * <p><strong>Callback 执行时机：</strong>
     * - 发送成功：Broker 返回 ACK 后
     * - 发送失败：重试次数耗尽后
     *
     * @param topic    目标主题
     * @param key     消息键
     * @param value   消息体
     * @param callback 回调函数
     * @return ProducerRecord 发送的记录
     */
    public ProducerRecord<String, String> sendWithCallback(String topic, String key, String value,
                                                            Callback callback) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        kafkaTemplate.send(record).whenComplete(
            (result, ex) -> callback.onCompletion(
                result != null ? result.getRecordMetadata() : null,
                ex instanceof Exception ? (Exception) ex : new Exception(ex)
            )
        );
        return record;
    }

    /**
     * 发送消息并捕获结果（同步等待 Callback 完成）
     *
     * <p>适用于需要在发送完成后执行某些操作的场景
     *
     * @param topic  目标主题
     * @param key    消息键
     * @param value  消息体
     * @return SendResult 发送结果
     * @throws Exception 发送失败
     */
    public SendResult<String, String> sendAndWait(String topic, String key, String value)
            throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<SendResult<String, String>> resultRef = new AtomicReference<>();
        AtomicReference<Exception> exRef = new AtomicReference<>();

        kafkaTemplate.send(record).whenComplete(
            (result, ex) -> {
                resultRef.set(result);
                exRef.set(ex instanceof Exception ? (Exception) ex : new Exception(ex));
                latch.countDown();
            }
        );

        if (!latch.await(5, TimeUnit.SECONDS)) {
            throw new Exception("Send timeout");
        }

        if (exRef.get() != null) {
            throw exRef.get();
        }

        return resultRef.get();
    }

    /**
     * 发送消息，使用内联 Callback 处理结果
     *
     * @param topic  目标主题
     * @param key    消息键
     * @param value  消息体
     * @param onSuccess 成功时执行
     * @param onFailure 失败时执行
     */
    public void sendInline(String topic, String key, String value,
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
     * 发送多条消息，等待所有消息发送完成
     *
     * @param topic   目标主题
     * @param messages 消息列表
     * @param timeout 超时时间
     * @return 所有发送结果
     * @throws Exception 有任何一条消息发送失败
     */
    public java.util.List<SendResult<String, String>> sendAllAndWait(String topic,
                                                                      java.util.List<String[]> messages,
                                                                      long timeout)
            throws Exception {
        CountDownLatch latch = new CountDownLatch(messages.size());
        java.util.List<SendResult<String, String>> results = java.util.Collections.synchronizedList(
            new java.util.ArrayList<>()
        );
        java.util.List<Exception> errors = java.util.Collections.synchronizedList(
            new java.util.ArrayList<>()
        );

        for (String[] msg : messages) {
            String key = msg[0];
            String value = msg[1];
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);

            kafkaTemplate.send(record).whenComplete(
                (result, ex) -> {
                    if (ex != null) {
                        errors.add(ex instanceof Exception ? (Exception) ex : new Exception(ex));
                    } else {
                        results.add(result);
                    }
                    latch.countDown();
                }
            );
        }

        if (!latch.await(timeout, TimeUnit.MILLISECONDS)) {
            throw new Exception("Send timeout, some messages not sent");
        }

        if (!errors.isEmpty()) {
            throw errors.get(0);
        }

        return results;
    }

    /**
     * 重试发送（示例：失败后重试 N 次）
     *
     * @param topic     目标主题
     * @param key       消息键
     * @param value     消息体
     * @param maxRetries 最大重试次数
     * @return 发送是否成功
     */
    public boolean sendWithRetry(String topic, String key, String value, int maxRetries) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        int attempts = 0;

        while (attempts <= maxRetries) {
            try {
                SendResult<String, String> result = kafkaTemplate.send(record).get(3, TimeUnit.SECONDS);
                System.out.printf("Send success after %d attempts: offset=%d%n",
                    attempts + 1, result.getRecordMetadata().offset());
                return true;
            } catch (Exception e) {
                attempts++;
                System.out.printf("Send failed (attempt %d/%d): %s%n", attempts, maxRetries, e.getMessage());
            }
        }

        return false;
    }

    public void close() {
        kafkaTemplate.destroy();
    }
}
