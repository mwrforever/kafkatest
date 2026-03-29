package com.person.test.kafkatest.rocketmq4.consumer;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RocketMQ4TagFilterConsumerTest {

    @Test
    void testTagFilterCreation() {
        RocketMQ4TagFilterConsumer consumer = new RocketMQ4TagFilterConsumer("localhost:9876", "test-group");
        assertNotNull(consumer);
        consumer.shutdown();
    }

    @Test
    void testTagFilterExpressions() {
        System.out.println("Tag Filter Expressions:");
        System.out.println("- * or null: All tags");
        System.out.println("- TAG_A: Only TAG_A");
        System.out.println("- TAG_A || TAG_B: Either TAG_A or TAG_B");
    }
}
