package com.person.test.kafkatest.kafka.producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/**
 * Kafka 事务消息生产者
 *
 * <p><strong>核心原理：</strong>
 * Kafka 的事务机制用于保证"Exactly Once"语义，通过事务协调器管理：
 * 1. 开启事务：beginTransaction()
 * 2. 发送消息：send() 消息到主题
 * 3. 提交事务：commitTransaction()
 * 4. 终止事务：abortTransaction()
 *
 * <p><strong>事务与 ISR 机制：</strong>
 * - Kafka 事务依赖 acks=all 确保所有 ISR 副本写入成功
 * - 事务协调器记录事务状态到内部 Topic（__transaction_state）
 * - 消费者需要配置 isolation.level=read_committed 避免读取未提交消息
 *
 * <p><strong>事务使用场景：</strong>
 * 1. 多主题消息原子性写入（跨分区需要分布式事务）
 * 2. 消息与数据库操作的原子性（数据库 + Kafka 组合）
 * 3. Exactly Once 语义保证
 *
 * <p><strong>生产环境调优：</strong>
 * - transaction.timeout.ms: 事务超时时间，默认 1 分钟
 * - enable.idempotence=true: 事务必须开启幂等性
 * - 合理设置 batch.size 和 linger.ms 减少事务延迟
 *
 * <p><strong>注意事项：</strong>
 * - 事务模式下，发送性能会下降（需要额外协调）
 * - 消费者也需要配置事务隔离级别
 * - 长事务会阻塞后续消息，建议控制事务时长
 *
 * @author MQ Learning
 */
public class KafkaTransactionProducer {

    private final KafkaProducer<String, String> kafkaProducer;
    private final String transactionalId;

    /**
     * 创建事务生产者
     *
     * @param bootstrapServers Kafka 地址
     * @param transactionalId 事务 ID，用于标识事务
     *                        相同 transactionalId 的生产者实例共享事务状态
     */
    public KafkaTransactionProducer(String bootstrapServers, String transactionalId) {
        this.transactionalId = transactionalId;

        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // 事务必须开启幂等性
        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // 使用 all 确保所有 ISR 副本写入
        configs.put(ProducerConfig.ACKS_CONFIG, "all");
        // 事务 ID，用于标识事务
        configs.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        // 事务超时时间（毫秒），默认 1 分钟
        configs.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 60000);

        this.kafkaProducer = new KafkaProducer<>(configs);
    }

    /**
     * 开启事务
     *
     * <p>必须在发送任何消息之前调用
     */
    public void beginTransaction() {
        kafkaProducer.initTransactions();
    }

    /**
     * 在事务中发送消息
     *
     * <p>消息会被缓存，直到事务提交才会真正发送
     *
     * @param topic  目标主题
     * @param key    消息键
     * @param value  消息体
     * @return RecordMetadata 发送结果（此时未确认）
     */
    public RecordMetadata sendInTransaction(String topic, String key, String value) {
        try {
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
            Future<RecordMetadata> future = kafkaProducer.send(record);
            // 注意：此时消息还未真正发送，只是缓存
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Send interrupted", e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Send failed", e);
        }
    }

    /**
     * 提交事务
     *
     * <p>所有在事务中发送的消息将被原子性提交
     */
    public void commitTransaction() {
        kafkaProducer.commitTransaction();
    }

    /**
     * 中止事务
     *
     * <p>所有在事务中发送的消息将被丢弃
     */
    public void abortTransaction() {
        kafkaProducer.abortTransaction();
    }

    /**
     * 执行事务（自动管理事务边界）
     *
     * <p>示例：保证消息和数据库操作原子性
     *
     * @param transaction 操作内容（可能抛出异常）
     * @param <T>        返回值类型
     * @return 事务操作结果
     */
    public <T> T executeTransaction(java.util.function.Supplier<T> transaction) {
        kafkaProducer.initTransactions();
        try {
            T result = transaction.get();
            kafkaProducer.commitTransaction();
            return result;
        } catch (Exception e) {
            kafkaProducer.abortTransaction();
            throw new RuntimeException("Transaction failed and aborted", e);
        }
    }

    /**
     * 批量发送消息到同一主题（事务模式）
     *
     * @param topic   目标主题
     * @param messages 消息列表，每项为 key:value 格式
     * @return 发送的消息数量
     */
    public int sendBatchInTransaction(String topic, List<String[]> messages) {
        kafkaProducer.initTransactions();
        try {
            for (String[] msg : messages) {
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, msg[0], msg[1]);
                kafkaProducer.send(record);
            }
            kafkaProducer.commitTransaction();
            return messages.size();
        } catch (Exception e) {
            kafkaProducer.abortTransaction();
            throw new RuntimeException("Batch send failed", e);
        }
    }

    /**
     * 跨主题事务
     *
     * <p>Kafka 事务可以保证多个主题的消息原子性写入
     *
     * @param messagesByTopic 各主题的消息映射
     */
    public void sendMultiTopicTransaction(Map<String, List<String[]>> messagesByTopic) {
        kafkaProducer.initTransactions();
        try {
            for (Map.Entry<String, List<String[]>> entry : messagesByTopic.entrySet()) {
                String topic = entry.getKey();
                for (String[] msg : entry.getValue()) {
                    ProducerRecord<String, String> record = new ProducerRecord<>(topic, msg[0], msg[1]);
                    kafkaProducer.send(record);
                }
            }
            kafkaProducer.commitTransaction();
        } catch (Exception e) {
            kafkaProducer.abortTransaction();
            throw new RuntimeException("Multi-topic transaction failed", e);
        }
    }

    /**
     * 关闭生产者
     */
    public void close() {
        kafkaProducer.close();
    }
}
