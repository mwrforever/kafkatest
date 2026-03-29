package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerInterceptor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * 消费者追踪拦截器 - 记录消息消费链路
 *
 * <p><strong>核心原理：</strong>
 * ConsumerInterceptor 在消息被 poll 返回之前/之后插入自定义逻辑。
 * 可以用于消息过滤、修改、监控等。
 *
 * <p><strong>拦截器方法说明：</strong>
 * 1. onConsume(): 在消息返回给消费者之前调用，可过滤或修改消息
 * 2. onCommit(): 在偏移量提交之后调用，可做提交监控
 *
 * <p><strong>使用场景：</strong>
 * - 链路追踪：解析 trace-id 头
 * - 消息过滤：根据条件过滤不需要的消息
 * - 消息修改：添加或修改消息内容
 * - 消费监控：记录消费延迟、速率等
 *
 * <p><strong>注意事项：</strong>
 * - onConsume() 会被频繁调用，避免耗时操作
 * - 过滤消息时返回 null 或空 ConsumerRecords
 * - 拦截器链顺序会影响最终结果
 *
 * @author MQ Learning
 */
public class TracingConsumerInterceptor implements ConsumerInterceptor<String, String> {

    private static final String TRACE_ID_HEADER = "trace-id";
    private static final String CONSUMER_TRACE_ID_HEADER = "consumer-trace-id";

    /**
     * 消费前拦截 - 解析追踪信息
     *
     * @param records 原始消息记录
     * @return 处理后的消息记录（可返回 null 过滤消息）
     */
    @Override
    public ConsumerRecords<String, String> onConsume(ConsumerRecords<String, String> records) {
        // 遍历每条消息，解析追踪头
        for (ConsumerRecord<String, String> record : records) {
            String traceId = extractTraceId(record);
            System.out.printf("[TRACE] Consuming: topic=%s, partition=%d, offset=%d, traceId=%s%n",
                record.topic(), record.partition(), record.offset(), traceId);

            // 检查是否需要过滤（示例：包含特定关键词的消息被过滤）
            if (record.value() != null && record.value().contains("FILTER_KEYWORD")) {
                System.out.printf("[TRACE] Filtering message with keyword: %s%n", record.value());
                // 注意：实际过滤需要在 onConsume 返回时排除
            }
        }

        // 如果需要过滤消息，可以创建新的 ConsumerRecords 排除某些记录
        return records;
    }

    /**
     * 偏移量提交后拦截 - 记录提交信息
     *
     * @param offsets 提交的偏移量映射
     */
    @Override
    public void onCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
            System.out.printf("[TRACE] Committed: topic=%s, partition=%d, offset=%d%n",
                entry.getKey().topic(),
                entry.getKey().partition(),
                entry.getValue().offset());
        }
    }

    /**
     * 关闭拦截器
     */
    @Override
    public void close() {
        // 清理资源
    }

    /**
     * 初始化配置
     */
    @Override
    public void configure(Map<String, ?> configs) {
        // 可在此读取配置
    }

    private String extractTraceId(ConsumerRecord<String, String> record) {
        Header traceHeader = record.headers().lastHeader(TRACE_ID_HEADER);
        if (traceHeader != null) {
            return new String(traceHeader.value(), StandardCharsets.UTF_8);
        }
        return "no-trace";
    }
}
