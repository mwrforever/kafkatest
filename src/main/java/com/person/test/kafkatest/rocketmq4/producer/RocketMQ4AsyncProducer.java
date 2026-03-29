package com.person.test.kafkatest.rocketmq4.producer;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.common.RemotingHelper;

import java.util.Map;
import java.util.concurrent.*;

/**
 * RocketMQ 4.x 异步消息生产者
 *
 * <p><strong>核心原理：</strong>
 * 异步发送不会阻塞发送线程，通过回调函数处理发送结果。
 * 适用于高吞吐量场景，但需要处理消息丢失的风险。
 *
 * <p><strong>异步发送特点：</strong>
 * - 非阻塞：发送后立即返回
 * - 回调通知：通过 SendCallback 处理成功/失败
 * - 高吞吐：适合大规模消息发送
 * - 可靠性略低：失败不重试（除非配置 retries）
 *
 * <p><strong>与 Kafka 异步发送对比：</strong>
 * - Kafka: send() 返回 Future，通过 Future.get() 或 Callback
 * - RocketMQ: sendAsync() 直接传入 SendCallback
 *
 * <p><strong>生产环境调优：</strong>
 * - 配置独立的回调线程池（避免阻塞发送）
 * - 设置合理的 sendMsgTimeout
 * - 监控异步发送失败率
 *
 * @author MQ Learning
 */
public class RocketMQ4AsyncProducer {

    private final DefaultMQProducer producer;
    private final String producerGroup;
    private final ExecutorService callbackExecutor;

    /**
     * 创建异步生产者
     *
     * @param namesrvAddr      NameServer 地址
     * @param producerGroup    生产者组名
     * @param callbackThreads  回调线程数
     */
    public RocketMQ4AsyncProducer(String namesrvAddr, String producerGroup, int callbackThreads) {
        this.producerGroup = producerGroup;
        this.callbackExecutor = Executors.newFixedThreadPool(callbackThreads);

        this.producer = new DefaultMQProducer(producerGroup);
        producer.setNamesrvAddr(namesrvAddr);
        producer.setSendMsgTimeout(3000);
        producer.setRetryTimesWhenSendFailed(2);
        producer.setMaxMessageSize(4194304);
        producer.setVipChannelEnabled(false);

        // 配置异步发送的线程池
        producer.setCallbackExecutor(callbackExecutor);

        start();
    }

    /**
     * 创建异步生产者（默认配置）
     */
    public RocketMQ4AsyncProducer(String namesrvAddr, String producerGroup) {
        this(namesrvAddr, producerGroup, 4);
    }

    private void start() {
        try {
            producer.start();
            System.out.println("[ROCKETMQ] Async Producer started: " + producerGroup);
        } catch (Exception e) {
            throw new RuntimeException("Failed to start RocketMQ producer", e);
        }
    }

    /**
     * 异步发送消息
     *
     * <p><strong>参数说明：</strong>
     * @param topic   目标主题
     * @param tags    消息标签
     * @param keys    消息键
     * @param body    消息体
     * @param callback 发送回调
     *
     * <p><strong>回调接口说明：</strong>
     * - onSuccess(SendResult): 发送成功
     * - onException(Throwable): 发送失败
     *
     * <p><strong>注意事项：</strong>
     * - 回调中不要做耗时操作，避免阻塞回调线程池
     * - 失败消息需要自行处理（如记录日志、重发）
     */
    public void sendAsync(String topic, String tags, String keys, String body, SendCallback callback) {
        try {
            Message message = new Message(topic, tags, keys, body.getBytes(RemotingHelper.DEFAULT_CHARSET));
            producer.send(message, callback);
            System.out.println("[ROCKETMQ] Async send initiated: topic=" + topic);
        } catch (Exception e) {
            throw new RuntimeException("Failed to send async message", e);
        }
    }

    /**
     * 异步发送消息（简化版）
     */
    public void sendAsync(String topic, String body, SendCallback callback) {
        sendAsync(topic, "*", "", body, callback);
    }

    /**
     * 异步发送消息（带自定义回调）
     *
     * @param topic       目标主题
     * @param tags        消息标签
     * @param keys        消息键
     * @param body        消息体
     * @param onSuccess   成功回调
     * @param onFailure   失败回调
     */
    public void sendAsync(String topic, String tags, String keys, String body,
                         java.util.function.Consumer<SendResult> onSuccess,
                         java.util.function.Consumer<Exception> onFailure) {
        SendCallback callback = new SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                if (onSuccess != null) {
                    onSuccess.accept(sendResult);
                }
            }

            @Override
            public void onException(Throwable e) {
                if (onFailure != null) {
                    onFailure.accept(new Exception(e));
                }
            }
        };

        sendAsync(topic, tags, keys, body, callback);
    }

    /**
     * 异步发送消息到指定队列
     */
    public void sendAsyncToQueue(String topic, String tags, String body, int queueId,
                                SendCallback callback) {
        try {
            Message message = new Message(topic, tags, "", body.getBytes(RemotingHelper.DEFAULT_CHARSET));

            producer.send(message, (mqs, msg, arg) -> mqs.get((Integer) arg), queueId, callback);
        } catch (Exception e) {
            callback.onException(e);
        }
    }

    /**
     * 异步批量发送
     *
     * @param topic    目标主题
     * @param messages 消息列表
     * @param callback 完成回调（所有消息发送完成后调用）
     */
    public void sendBatchAsync(String topic, java.util.List<String> messages, Runnable callback) {
        CountDownLatch latch = new CountDownLatch(messages.size());
        java.util.List<Exception> errors = new java.util.concurrent.CopyOnWriteArrayList<>();

        for (String body : messages) {
            SendCallback sendCallback = new SendCallback() {
                @Override
                public void onSuccess(SendResult result) {
                    latch.countDown();
                }

                @Override
                public void onException(Throwable e) {
                    errors.add(new Exception(e));
                    latch.countDown();
                }
            };

            try {
                Message message = new Message(topic, "*", "", body.getBytes(RemotingHelper.DEFAULT_CHARSET));
                producer.send(message, sendCallback);
            } catch (Exception e) {
                errors.add(e);
                latch.countDown();
            }
        }

        // 等待所有消息发送完成
        try {
            latch.await();
            if (callback != null) {
                callback.run();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 发送并等待（伪异步，实际上等待 Future）
     *
     * @param topic   目标主题
     * @param tags    消息标签
     * @param keys    消息键
     * @param body    消息体
     * @param timeout 超时时间
     * @return SendResult 发送结果
     */
    public SendResult sendAsyncWithTimeout(String topic, String tags, String keys, String body,
                                          long timeout, TimeUnit unit) throws Exception {
        Message message = new Message(topic, tags, keys, body.getBytes(RemotingHelper.DEFAULT_CHARSET));

        SendCallback callback = new SendCallback() {
            @Override
            public void onSuccess(SendResult result) {
                // 完成
            }

            @Override
            public void onException(Throwable e) {
                // 失败
            }
        };

        // 异步发送但等待结果
        return producer.send(message, callback, timeout);
    }

    /**
     * 带追踪的异步发送
     *
     * @param topic   目标主题
     * @param tags    消息标签
     * @param keys    消息键
     * @param body    消息体
     * @param traceId 追踪 ID
     */
    public void sendAsyncWithTrace(String topic, String tags, String keys, String body, String traceId) {
        Map<String, String> properties = new java.util.HashMap<>();
        properties.put("trace-id", traceId);

        SendCallback callback = new SendCallback() {
            @Override
            public void onSuccess(SendResult result) {
                System.out.printf("[TRACE] Async send success: traceId=%s, msgId=%s%n",
                    traceId, result.getMsgId());
            }

            @Override
            public void onException(Throwable e) {
                System.err.printf("[TRACE] Async send failed: traceId=%s, error=%s%n",
                    traceId, e.getMessage());
            }
        };

        sendAsync(topic, tags, keys, body, callback);
    }

    /**
     * 关闭生产者
     */
    public void shutdown() {
        callbackExecutor.shutdown();
        try {
            if (!callbackExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                callbackExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            callbackExecutor.shutdownNow();
        }
        producer.shutdown();
        System.out.println("[ROCKETMQ] Async Producer shutdown: " + producerGroup);
    }
}
