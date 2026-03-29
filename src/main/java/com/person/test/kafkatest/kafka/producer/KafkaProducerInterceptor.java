package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Kafka 拦截器生产者
 *
 * <p><strong>核心原理：</strong>
 * 拦截器链按配置顺序执行，通过配置 interceptor.classes 指定多个拦截器。
 * 消息先经过第一个拦截器的 onSend()，再经过第二个...依次类推。
 * 发送完成后，按相反顺序调用 onAcknowledgement()。
 *
 * <p><strong>拦截器执行顺序：</strong>
 * onSend(): Interceptor1 -> Interceptor2 -> ... -> Serializer -> Broker
 * onAck(): Broker -> Serializer -> InterceptorN -> ... -> Interceptor2 -> Interceptor1
 *
 * <p><strong>生产环境使用建议：</strong>
 * - 监控类拦截器：放在最后，确保统计完整
 * - 修改类拦截器：放在最前，避免被其他拦截器修改
 * - 过滤类拦截器：放在最前，避免无效消息进入后续处理
 *
 * @author MQ Learning
 */
public class KafkaProducerInterceptor {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaProducerInterceptor(String bootstrapServers) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.ACKS_CONFIG, "all");
        configs.put(ProducerConfig.RETRIES_CONFIG, 3);
        // 配置多个拦截器
        configs.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG,
            List.of(
                TracingProducerInterceptor.class.getName(),
                ProducerLatencyInterceptor.class.getName()
            ));

        ProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(configs);
        this.kafkaTemplate = new KafkaTemplate<>(factory);
    }

    /**
     * 发送消息（经过拦截器链）
     */
    public SendResult<String, String> send(String topic, String key, String value)
            throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        return kafkaTemplate.send(record).get();
    }

    /**
     * 发送消息带头信息
     */
    public SendResult<String, String> sendWithHeaders(String topic, String key, String value,
                                                       Iterable<Header> headers)
            throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, key, value, headers);
        return kafkaTemplate.send(record).get();
    }

    public void close() {
        kafkaTemplate.destroy();
    }
}