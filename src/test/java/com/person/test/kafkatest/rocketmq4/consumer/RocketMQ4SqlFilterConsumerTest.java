package com.person.test.kafkatest.rocketmq4.consumer;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RocketMQ4SqlFilterConsumerTest {

    @Test
    void testSqlFilterCreation() {
        RocketMQ4SqlFilterConsumer consumer = new RocketMQ4SqlFilterConsumer("localhost:9876", "test-sql-group");
        assertNotNull(consumer);
        consumer.shutdown();
    }

    @Test
    void testSqlFilterExamples() {
        System.out.println("SQL92 Filter Examples:");
        System.out.println("- age > 18");
        System.out.println("- type = 'VIP'");
        System.out.println("- color IN ('red', 'blue', 'green')");
        System.out.println("- price BETWEEN 100 AND 500");
        System.out.println("- name IS NOT NULL");
    }
}
