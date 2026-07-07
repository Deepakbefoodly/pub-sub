package com.interview.pubsub;

import com.interview.pubsub.broker.Broker;
import com.interview.pubsub.consumer.Consumer;
import com.interview.pubsub.publisher.Publisher;

import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {

    public static void main(String[] args) throws InterruptedException {
        Broker broker = new Broker(Clock.systemUTC());

        demoParallelPublishingAndMultipleConsumers(broker);
        System.out.println();
        demoGracefulExceptionHandling(broker);
        System.out.println();
        demoOffsetResumption(broker);
        System.out.println();
        demoRetention(broker);

        broker.close();
    }

    private static void demoParallelPublishingAndMultipleConsumers(Broker broker) throws InterruptedException {
        System.out.println("--- Parallel publishing + multiple independent consumers ---");
        broker.createTopic("orders", Duration.ofMinutes(10));

        Publisher publisherA = broker.createPublisher("publisher-A", "orders");
        Publisher publisherB = broker.createPublisher("publisher-B", "orders");

        AtomicInteger consumer1Count = new AtomicInteger(0);
        AtomicInteger consumer2Count = new AtomicInteger(0);
        Consumer consumer1 = broker.createConsumer("consumer-1", "orders", msg -> consumer1Count.incrementAndGet());
        Consumer consumer2 = broker.createConsumer("consumer-2", "orders", msg -> consumer2Count.incrementAndGet());

        // Two publishers publishing in parallel from separate threads.
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch latch = new CountDownLatch(2);
        pool.submit(() -> {
            for (int i = 1; i <= 10; i++) publisherA.publish("order-A-" + i);
            latch.countDown();
        });
        pool.submit(() -> {
            for (int i = 1; i <= 10; i++) publisherB.publish("order-B-" + i);
            latch.countDown();
        });
        latch.await();
        pool.shutdown();

        waitUntil(() -> consumer1Count.get() == 20 && consumer2Count.get() == 20, 2000);

        System.out.println("Total messages published: 20 (10 from each publisher)");
        System.out.println("consumer-1 received: " + consumer1Count.get());
        System.out.println("consumer-2 received: " + consumer2Count.get());
        System.out.println("Both consumers independently received all 20 messages.");

        consumer1.close();
        consumer2.close();
    }

    private static void demoGracefulExceptionHandling(Broker broker) throws InterruptedException {
        System.out.println("--- Graceful exception handling ---");
        broker.createTopic("payments", Duration.ofMinutes(10));
        Publisher publisher = broker.createPublisher("payment-publisher", "payments");

        AtomicInteger processedCount = new AtomicInteger(0);
        Consumer consumer = broker.createConsumer("payment-consumer", "payments", message -> {
            if (message.content().equals("corrupt-payment")) {
                throw new RuntimeException("simulated processing failure for: " + message.content());
            }
            processedCount.incrementAndGet();
        });

        publisher.publish("payment-1");
        publisher.publish("corrupt-payment"); // listener throws for this one
        publisher.publish("payment-3");

        waitUntil(() -> consumer.getLastProcessedOffset() == 2, 2000);

        System.out.println("Published 3 messages, one of which the listener throws on.");
        System.out.println("Successfully processed count: " + processedCount.get() + " (expected 2)");
        System.out.println("Consumer's last processed offset: " + consumer.getLastProcessedOffset()
                + " (expected 2 -- the consumer did not get stuck on the failing message)");

        consumer.close();
    }

    private static void demoOffsetResumption(Broker broker) throws InterruptedException {
        System.out.println("--- Consumer offset management (stop, resume) ---");
        broker.createTopic("events", Duration.ofMinutes(10));
        Publisher publisher = broker.createPublisher("event-publisher", "events");

        publisher.publish("event-1");
        publisher.publish("event-2");

        AtomicInteger firstRunCount = new AtomicInteger(0);
        Consumer consumer = broker.createConsumer("event-consumer", "events", msg -> firstRunCount.incrementAndGet());
        waitUntil(() -> firstRunCount.get() == 2, 2000);

        long resumeOffset = consumer.getLastProcessedOffset();
        consumer.close();
        System.out.println("First consumer processed " + firstRunCount.get() + " messages, committed offset " + resumeOffset);

        publisher.publish("event-3");
        publisher.publish("event-4");

        AtomicInteger resumedCount = new AtomicInteger(0);
        Consumer resumedConsumer = broker.createConsumer("event-consumer-resumed", "events", msg -> {
            resumedCount.incrementAndGet();
            System.out.println("  resumed consumer received: " + msg.content());
        }, resumeOffset);
        waitUntil(() -> resumedCount.get() == 2, 2000);

        System.out.println("Resumed consumer (starting after offset " + resumeOffset
                + ") received exactly the 2 new messages, not the 2 already-processed ones.");

        resumedConsumer.close();
    }

    private static void demoRetention(Broker broker) throws InterruptedException {
        System.out.println("--- Retention ---");
        broker.createTopic("ephemeral", Duration.ofMillis(300));
        Publisher publisher = broker.createPublisher("ephemeral-publisher", "ephemeral");

        publisher.publish("short-lived-message-1");
        publisher.publish("short-lived-message-2");
        System.out.println("Published 2 messages to a topic with a 300ms retention period.");

        Thread.sleep(700); // long enough for both the retention window and a purge cycle to pass

        AtomicInteger receivedAfterExpiry = new AtomicInteger(0);
        Consumer consumer = broker.createConsumer("ephemeral-consumer", "ephemeral", msg -> receivedAfterExpiry.incrementAndGet());
        Thread.sleep(300); // give the consumer a moment to poll

        System.out.println("A fresh consumer starting from earliest received: " + receivedAfterExpiry.get()
                + " messages (expected 0 -- both were purged by retention before it subscribed)");

        consumer.close();
    }

    @FunctionalInterface
    private interface Condition {
        boolean check();
    }

    private static void waitUntil(Condition condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.check()) {
                return;
            }
            Thread.sleep(20);
        }
    }
}
