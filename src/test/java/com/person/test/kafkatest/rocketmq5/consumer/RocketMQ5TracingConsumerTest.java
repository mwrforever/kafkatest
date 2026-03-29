package com.person.test.kafkatest.rocketmq5.consumer;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RocketMQ5TracingConsumerTest {
    @Test
    void testTracingConsumerCreation() {
        RocketMQ5TracingConsumer consumer = new RocketMQ5TracingConsumer("localhost:8081", "test-trace-group");
        assertNotNull(consumer);
        consumer.shutdown();
    }
}
