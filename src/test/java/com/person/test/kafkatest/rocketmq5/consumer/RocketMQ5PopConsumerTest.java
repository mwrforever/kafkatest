package com.person.test.kafkatest.rocketmq5.consumer;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RocketMQ5PopConsumerTest {
    @Test
    void testPopConsumerCreation() {
        RocketMQ5PopConsumer consumer = new RocketMQ5PopConsumer("localhost:8081", "test-pop-group");
        assertNotNull(consumer);
        consumer.shutdown();
    }
}
