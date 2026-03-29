package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

/**
 * Kafka 消费者拦截器演示
 *
 * <p><strong>核心原理：</strong>
 * 消费者拦截器链通过配置 consumer.interceptor.classes 指定。
 * 可以同时配置多个拦截器，按顺序执行。
 *
 * <p><strong>执行顺序：</strong>
 * Broker -> Interceptor1.onConsume() -> Interceptor2.onConsume() -> ... -> Consumer
 *
 * @author MQ Learning
 */
public class KafkaConsumerInterceptor {

    private final KafkaConsumer<String, String> consumer;

    public KafkaConsumerInterceptor(String bootstrapServers, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());
        // 配置拦截器链
        props.put(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
            List.of(
                TracingConsumerInterceptor.class.getName(),
                MetricsConsumerInterceptor.class.getName()
            ));

        this.consumer = new KafkaConsumer<>(props);
    }

    public void subscribe(Collection<String> topics) {
        consumer.subscribe(topics);
    }

    public void consume(java.util.function.Consumer<ConsumerRecord<String, String>> processor) {
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    processor.accept(record);
                }
            }
        } finally {
            close();
        }
    }

    public void close() {
        consumer.close();
    }
}
