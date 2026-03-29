package com.person.test.kafkatest.rocketmq5.consumer;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RocketMQ5DelayConsumerTest {
    @Test
    void testDelayConsumerCreation() {
        RocketMQ5DelayConsumer consumer = new RocketMQ5DelayConsumer("localhost:8081", "test-delay-group");
        assertNotNull(consumer);
        consumer.shutdown();
    }
}
