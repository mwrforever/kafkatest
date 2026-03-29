package com.person.test.kafkatest.rocketmq5.consumer;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RocketMQ5RetryConsumerTest {
    @Test
    void testRetryConsumerCreation() {
        RocketMQ5RetryConsumer consumer = new RocketMQ5RetryConsumer("localhost:8081", "test-retry-group", 3);
        assertNotNull(consumer);
        consumer.shutdown();
    }
}
