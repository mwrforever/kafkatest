package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * 消息追踪拦截器 - 为每条消息添加追踪 ID
 *
 * <p><strong>核心原理：</strong>
 * ProducerInterceptor 在消息发送前和发送后插入自定义逻辑。
 * 可以在发送前添加追踪头，在发送后记录发送结果。
 *
 * <p><strong>拦截器方法说明：</strong>
 * 1. onSend(): 在消息序列化之前调用，可修改消息内容或添加头信息
 * 2. onAcknowledgement(): 在消息被 ACK 或发送失败后调用，可做统计/监控
 * 3. close(): 拦截器关闭时调用，用于释放资源
 *
 * <p><strong>使用场景：</strong>
 * - 链路追踪（添加 trace-id）
 * - 消息监控（记录发送耗时）
 * - 消息过滤（根据条件过滤）
 * - 消息修改（添加元数据）
 *
 * <p><strong>注意事项：</strong>
 * - onSend() 会影响性能，避免做耗时操作
 * - onAcknowledgement() 在 IO 线程中执行，不要阻塞
 * - 拦截器按配置顺序执行，形成拦截器链
 *
 * @author MQ Learning
 */
public class TracingProducerInterceptor implements ProducerInterceptor<String, String> {

    private static final String TRACE_ID_HEADER = "trace-id";
    private static final String TRACE_ID_GENERATOR = "kafka-interceptor";

    /**
     * 发送前拦截 - 添加追踪 ID
     *
     * @param record 原始消息记录
     * @return 修改后的记录（可以是新创建的 ProducerRecord）
     */
    @Override
    public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
        // 创建新的 Headers 添加追踪信息
        RecordHeaders headers = new RecordHeaders();

        // 保留原有的 Headers
        if (record.headers() != null) {
            for (Header header : record.headers()) {
                headers.add(header);
            }
        }

        // 添加追踪 ID
        String traceId = generateTraceId();
        headers.add(TRACE_ID_HEADER, traceId.getBytes(StandardCharsets.UTF_8));

        // 返回新的 ProducerRecord，携带追踪头
        return new ProducerRecord<>(
            record.topic(),
            record.partition(),
            record.timestamp(),
            record.key(),
            record.value(),
            headers
        );
    }

    /**
     * 发送结果拦截 - 记录发送结果
     *
     * @param metadata 发送成功的元数据（可为 null）
     * @param exception 发送失败的异常（成功时为 null）
     */
    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        if (exception != null) {
            // 发送失败，记录错误日志
            System.err.printf("[TRACE] Send failed: topic=%s, error=%s%n",
                metadata != null ? metadata.topic() : "unknown",
                exception.getMessage());
        } else {
            // 发送成功
            String traceId = extractTraceId(metadata);
            System.out.printf("[TRACE] Send success: topic=%s, partition=%d, offset=%d, traceId=%s%n",
                metadata.topic(),
                metadata.partition(),
                metadata.offset(),
                traceId);
        }
    }

    /**
     * 关闭时清理资源
     */
    @Override
    public void close() {
        // 无需清理资源
    }

    /**
     * 初始化配置
     *
     * @param configs 生产者配置
     */
    @Override
    public void configure(java.util.Map<String, ?> configs) {
        // 可在此读取配置
    }

    private String generateTraceId() {
        return TRACE_ID_GENERATOR + "-" + UUID.randomUUID().toString();
    }

    private String extractTraceId(RecordMetadata metadata) {
        if (metadata != null && metadata.headers() != null) {
            Header traceHeader = metadata.headers().lastHeader(TRACE_ID_HEADER);
            if (traceHeader != null) {
                return new String(traceHeader.value(), StandardCharsets.UTF_8);
            }
        }
        return "unknown";
    }
}