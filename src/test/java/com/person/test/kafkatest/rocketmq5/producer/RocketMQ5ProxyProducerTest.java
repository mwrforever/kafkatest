package com.person.test.kafkatest.rocketmq5.producer;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RocketMQ5ProxyProducerTest {

    @Test
    void testProxyProducerCreation() {
        RocketMQ5ProxyProducer producer = new RocketMQ5ProxyProducer(
            "localhost:8081", "test-5x-group", "rocketmq", "12345678");
        assertNotNull(producer);
        producer.shutdown();
    }

    @Test
    void testRocketMQ5Vs4() {
        System.out.println("RocketMQ 5.x vs 4.x:");
        System.out.println("====================");
        System.out.println();
        System.out.println("5.x Changes:");
        System.out.println("- Proxy layer for protocol handling");
        System.out.println("- gRPC instead of Remoting");
        System.out.println("- Simpler client, more complex deployment");
        System.out.println("- Better cross-language support");
        System.out.println();
        System.out.println("4.x:");
        System.out.println("- Direct Broker communication");
        System.out.println("- Custom Remoting protocol");
        System.out.println("- More deployment options");
    }
}