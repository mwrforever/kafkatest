package com.person.test.kafkatest.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Kafka 时间戳查询消费者
 *
 * <p><strong>核心原理：</strong>
 * Kafka 支持通过 timestamps 查找对应的 offset。
 * 使用 offsetsForTimes() 方法可以找到指定时间戳之后的第一条消息的 offset。
 *
 * <p><strong>时间戳类型：</strong>
 * 1. CreateTime：消息创建时间（producer 发送时设置）
 * 2. LogAppendTime：消息写入 Broker 时间
 *
 * <p><strong>使用场景：</strong>
 * 1. 定时追回：从某个时间点开始重新消费
 * 2. 故障恢复：根据时间戳恢复数据
 * 3. 数据对账：按时间范围提取数据
 * 4. 增量消费：只消费特定时间段的消息
 *
 * <p><strong>offsetsForTimes() 行为：</strong>
 * - 输入：Map<TopicPartition, Long> 时间戳（毫秒）
 * - 输出：Map<TopicPartition, OffsetAndTimestamp> 对应时间的 offset
 * - 如果该时间戳之前没有消息，返回该分区最小 offset
 * - 如果该时间戳之后没有消息（超出范围），返回 null
 *
 * <p><strong>注意事项：</strong>
 * - 时间戳必须在消息保留期内（默认 7 天）
 * - 时间戳是毫秒精度
 * - 多个分区并行查询效率更高
 *
 * @author MQ Learning
 */
public class KafkaOffsetsForTimesConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final String groupId;

    /**
     * 创建时间戳查询消费者
     */
    public KafkaOffsetsForTimesConsumer(String bootstrapServers, String groupId) {
        this.groupId = groupId;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.name());

        this.consumer = new KafkaConsumer<>(props);
    }

    /**
     * 订阅主题
     */
    public void subscribe(Collection<String> topics) {
        consumer.subscribe(topics);
    }

    /**
     * 根据时间戳查找 offset
     *
     * @param timestamp  时间戳（毫秒）
     * @return 每个分区对应的 offset 和时间戳
     */
    public Map<TopicPartition, OffsetAndTimestamp> findOffsetsForTime(long timestamp) {
        // 等待分配分区
        consumer.poll(Duration.ofMillis(100));

        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment.isEmpty()) {
            throw new IllegalStateException("No partitions assigned");
        }

        // 构建时间戳查询
        Map<TopicPartition, Long> timestampsToSearch = new HashMap<>();
        for (TopicPartition partition : assignment) {
            timestampsToSearch.put(partition, timestamp);
        }

        // 查询 offset
        Map<TopicPartition, OffsetAndTimestamp> result = consumer.offsetsForTimes(timestampsToSearch);

        System.out.println("Offsets for timestamp " + timestamp + ":");
        for (Map.Entry<TopicPartition, OffsetAndTimestamp> entry : result.entrySet()) {
            if (entry.getValue() != null) {
                System.out.printf("  Partition %d: offset=%d, timestamp=%d%n",
                    entry.getKey().partition(),
                    entry.getValue().offset(),
                    entry.getValue().timestamp());
            } else {
                System.out.printf("  Partition %d: no message after timestamp%n",
                    entry.getKey().partition());
            }
        }

        return result;
    }

    /**
     * 根据时间字符串查找 offset
     *
     * @param timestampStr 时间字符串（格式：yyyy-MM-dd HH:mm:ss）
     * @return 每个分区对应的 offset 和时间戳
     */
    public Map<TopicPartition, OffsetAndTimestamp> findOffsetsForTimeString(String timestampStr) {
        LocalDateTime dateTime = LocalDateTime.parse(timestampStr,
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        long timestamp = dateTime.toInstant(ZoneId.systemDefault().getRules().getOffset(dateTime))
            .toEpochMilli();
        return findOffsetsForTime(timestamp);
    }

    /**
     * 根据时间戳消费消息
     *
     * <p>从指定时间戳开始消费消息
     *
     * @param timestamp 时间戳（毫秒）
     * @param processor 消息处理器
     */
    public void consumeFromTime(long timestamp, Consumer<ConsumerRecord<String, String>> processor) {
        // 等待分配分区
        consumer.poll(Duration.ofMillis(100));

        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment.isEmpty()) {
            throw new IllegalStateException("No partitions assigned");
        }

        // 查找时间戳对应的 offset
        Map<TopicPartition, Long> timestampsToSearch = new HashMap<>();
        for (TopicPartition partition : assignment) {
            timestampsToSearch.put(partition, timestamp);
        }

        Map<TopicPartition, OffsetAndTimestamp> offsets = consumer.offsetsForTimes(timestampsToSearch);

        // 跳转到对应 offset
        for (Map.Entry<TopicPartition, OffsetAndTimestamp> entry : offsets.entrySet()) {
            if (entry.getValue() != null) {
                consumer.seek(entry.getKey(), entry.getValue().offset());
                System.out.printf("[TIME-SEARCH] Seeked partition %d to offset %d (timestamp %d)%n",
                    entry.getKey().partition(),
                    entry.getValue().offset(),
                    entry.getValue().timestamp());
            }
        }

        // 开始消费
        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, String> record : records) {
                processor.accept(record);
            }
        }
    }

    /**
     * 消费指定时间范围内的消息
     *
     * @param startTime 开始时间戳（毫秒）
     * @param endTime   结束时间戳（毫秒）
     * @param processor 消息处理器
     */
    public void consumeInTimeRange(long startTime, long endTime,
                                  Consumer<ConsumerRecord<String, String>> processor) {
        consumer.poll(Duration.ofMillis(100));

        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment.isEmpty()) {
            return;
        }

        // 查找开始时间对应的 offset
        Map<TopicPartition, Long> timestampsToSearch = new HashMap<>();
        for (TopicPartition partition : assignment) {
            timestampsToSearch.put(partition, startTime);
        }

        Map<TopicPartition, OffsetAndTimestamp> startOffsets = consumer.offsetsForTimes(timestampsToSearch);

        // 跳转到开始位置
        for (Map.Entry<TopicPartition, OffsetAndTimestamp> entry : startOffsets.entrySet()) {
            if (entry.getValue() != null) {
                consumer.seek(entry.getKey(), entry.getValue().offset());
            } else {
                consumer.seekToBeginning(Collections.singleton(entry.getKey()));
            }
        }

        // 消费直到结束时间
        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

            for (ConsumerRecord<String, String> record : records) {
                // 检查是否在时间范围内
                if (record.timestamp() > endTime) {
                    System.out.println("[TIME-SEARCH] Reached end time, stopping");
                    return;
                }
                processor.accept(record);
            }
        }
    }

    /**
     * 查找最早的可用 offset（考虑消息保留期）
     *
     * @return 各分区的最早可用 offset
     */
    public Map<TopicPartition, Long> findEarliestRetainedOffsets() {
        consumer.poll(Duration.ofMillis(100));

        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment.isEmpty()) {
            return Collections.emptyMap();
        }

        // earliestOffsets() 返回 earliest offset
        Map<TopicPartition, Long> earliestOffsets = consumer.beginningOffsets(assignment);

        System.out.println("Earliest retained offsets:");
        for (Map.Entry<TopicPartition, Long> entry : earliestOffsets.entrySet()) {
            System.out.printf("  Partition %d: offset=%d%n",
                entry.getKey().partition(), entry.getValue());
        }

        return earliestOffsets;
    }

    /**
     * 根据时间戳范围找到分区
     *
     * @param startTime 开始时间
     * @param endTime   结束时间
     * @return 时间范围内有消息的分区
     */
    public Map<TopicPartition, OffsetAndTimestamp> findPartitionsInTimeRange(long startTime, long endTime) {
        consumer.poll(Duration.ofMillis(100));

        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment.isEmpty()) {
            return Collections.emptyMap();
        }

        // 找到 startTime 对应的 offset
        Map<TopicPartition, Long> timestamps = new HashMap<>();
        for (TopicPartition partition : assignment) {
            timestamps.put(partition, startTime);
        }
        Map<TopicPartition, OffsetAndTimestamp> startOffsets = consumer.offsetsForTimes(timestamps);

        // 找到 endTime 对应的 offset
        for (TopicPartition partition : assignment) {
            timestamps.put(partition, endTime);
        }
        Map<TopicPartition, OffsetAndTimestamp> endOffsets = consumer.offsetsForTimes(timestamps);

        // 筛选出时间范围内有消息的分区
        Map<TopicPartition, OffsetAndTimestamp> result = new HashMap<>();
        for (TopicPartition partition : assignment) {
            OffsetAndTimestamp start = startOffsets.get(partition);
            OffsetAndTimestamp end = endOffsets.get(partition);

            if (start != null && end != null && start.offset() <= end.offset()) {
                result.put(partition, start);
            }
        }

        return result;
    }

    /**
     * 获取分区的时间范围
     *
     * @return 各分区的最早和最晚消息时间戳
     */
    public Map<TopicPartition, TimeRange> getPartitionTimeRanges() {
        consumer.poll(Duration.ofMillis(100));

        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment.isEmpty()) {
            return Collections.emptyMap();
        }

        Map<TopicPartition, TimeRange> result = new HashMap<>();

        for (TopicPartition partition : assignment) {
            // 获取最早 offset
            long earliestOffset = consumer.beginningOffsets(Collections.singleton(partition))
                .get(partition);

            // 获取最晚 offset
            long latestOffset = consumer.endOffsets(Collections.singleton(partition))
                .get(partition);

            // 获取最早 offset 对应的时间戳
            Map<TopicPartition, OffsetAndTimestamp> timestamps =
                consumer.offsetsForTimes(Collections.singletonMap(partition, 0L));
            OffsetAndTimestamp earliestTimestamp = timestamps.get(partition);

            // 获取最晚 offset 对应的时间戳（需要 seek 然后获取）
            consumer.seek(partition, latestOffset - 1);
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
            long latestTimestamp = 0;
            for (ConsumerRecord<String, String> record : records) {
                if (record.partition() == partition.partition()) {
                    latestTimestamp = record.timestamp();
                    break;
                }
            }

            result.put(partition, new TimeRange(
                earliestTimestamp != null ? earliestTimestamp.timestamp() : 0,
                latestTimestamp
            ));

            System.out.printf("[TIME-RANGE] Partition %d: %s%n",
                partition.partition(), result.get(partition));
        }

        return result;
    }

    /**
     * 关闭消费者
     */
    public void close() {
        try {
            consumer.close();
        } catch (Exception e) {
            System.err.println("Error closing consumer: " + e.getMessage());
        }
    }

    /**
     * 时间范围
     */
    public static class TimeRange {
        private final long startTime;
        private final long endTime;

        public TimeRange(long startTime, long endTime) {
            this.startTime = startTime;
            this.endTime = endTime;
        }

        public long getStartTime() {
            return startTime;
        }

        public long getEndTime() {
            return endTime;
        }

        @Override
        public String toString() {
            return String.format("TimeRange{start=%d, end=%d}", startTime, endTime);
        }
    }
}
