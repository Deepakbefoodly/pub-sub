package com.interview.pubsub;

import com.interview.pubsub.broker.Broker;
import com.interview.pubsub.consumer.Consumer;
import com.interview.pubsub.core.Topic;
import com.interview.pubsub.exception.DuplicateTopicException;
import com.interview.pubsub.exception.TopicNotFoundException;
import com.interview.pubsub.model.Message;
import com.interview.pubsub.publisher.Publisher;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.interview.pubsub.TestRunner.assertEquals;
import static com.interview.pubsub.TestRunner.assertThrows;
import static com.interview.pubsub.TestRunner.assertTrue;

public class PubSubTest {

    public static void main(String[] args) {
        TestRunner.run("parallel publishers get unique, gapless offsets", PubSubTest::testParallelPublishersAssignUniqueOffsets);
        TestRunner.run("multiple consumers independently receive every message", PubSubTest::testMultipleConsumersReceiveAllMessagesIndependently);
        TestRunner.run("a failing listener doesn't stop the consumer", PubSubTest::testConsumerContinuesAfterListenerException);
        TestRunner.run("a resumed consumer doesn't reprocess already-committed messages", PubSubTest::testConsumerResumesFromCommittedOffset);
        TestRunner.run("retention purges expired messages", PubSubTest::testRetentionPurgesExpiredMessages);
        TestRunner.run("getMessagesAfter respects batch size and ordering", PubSubTest::testGetMessagesAfterOrderingAndBatchSize);
        TestRunner.run("publishing/consuming an unknown topic throws", PubSubTest::testTopicNotFoundThrows);
        TestRunner.run("creating a duplicate topic throws", PubSubTest::testDuplicateTopicThrows);

        TestRunner.printSummary();
    }

    private static void testParallelPublishersAssignUniqueOffsets() throws InterruptedException {
        Broker broker = new Broker(Clock.systemUTC());
        broker.createTopic("orders", Duration.ofMinutes(10));

        int publisherCount = 8;
        int messagesPerPublisher = 100;
        ExecutorService pool = Executors.newFixedThreadPool(publisherCount);
        CountDownLatch latch = new CountDownLatch(publisherCount);
        Set<Long> allOffsets = ConcurrentHashMap.newKeySet();

        for (int p = 0; p < publisherCount; p++) {
            Publisher publisher = broker.createPublisher("publisher-" + p, "orders");
            pool.submit(() -> {
                try {
                    for (int i = 0; i < messagesPerPublisher; i++) {
                        long offset = publisher.publish("msg-" + i);
                        boolean wasNew = allOffsets.add(offset);
                        if (!wasNew) {
                            throw new IllegalStateException("duplicate offset assigned: " + offset);
                        }
                    }
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await();
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        int expectedTotal = publisherCount * messagesPerPublisher;
        assertEquals(expectedTotal, allOffsets.size(), "every publish call across all threads should get a unique offset");
        for (long expectedOffset = 0; expectedOffset < expectedTotal; expectedOffset++) {
            assertTrue(allOffsets.contains(expectedOffset), "offsets should be gapless; missing offset " + expectedOffset);
        }

        broker.close();
    }

    private static void testMultipleConsumersReceiveAllMessagesIndependently() throws InterruptedException {
        Broker broker = new Broker(Clock.systemUTC());
        broker.createTopic("orders", Duration.ofMinutes(10));
        Publisher publisher = broker.createPublisher("publisher", "orders");

        AtomicInteger fastConsumerCount = new AtomicInteger(0);
        AtomicInteger slowConsumerCount = new AtomicInteger(0);
        Consumer fastConsumer = broker.createConsumer("fast", "orders", msg -> fastConsumerCount.incrementAndGet());
        Consumer slowConsumer = broker.createConsumer("slow", "orders", msg -> {
            Thread.sleep(20); // deliberately slower than the fast consumer
            slowConsumerCount.incrementAndGet();
        });

        int messageCount = 15;
        for (int i = 0; i < messageCount; i++) {
            publisher.publish("event-" + i);
        }

        waitUntil(() -> fastConsumerCount.get() == messageCount && slowConsumerCount.get() == messageCount, 3000);

        assertEquals(messageCount, fastConsumerCount.get(), "fast consumer should receive every message");
        assertEquals(messageCount, slowConsumerCount.get(), "slow consumer should eventually receive every message too, independently of the fast one");

        fastConsumer.close();
        slowConsumer.close();
        broker.close();
    }

    private static void testConsumerContinuesAfterListenerException() throws InterruptedException {
        Broker broker = new Broker(Clock.systemUTC());
        broker.createTopic("payments", Duration.ofMinutes(10));
        Publisher publisher = broker.createPublisher("publisher", "payments");

        AtomicInteger successCount = new AtomicInteger(0);
        Consumer consumer = broker.createConsumer("consumer", "payments", message -> {
            if (message.content().equals("bad")) {
                throw new RuntimeException("boom");
            }
            successCount.incrementAndGet();
        });

        publisher.publish("good-1");
        publisher.publish("bad");
        publisher.publish("good-2");

        waitUntil(() -> consumer.getLastProcessedOffset() == 2, 2000);

        assertEquals(2, successCount.get(), "both good messages should be processed despite the failure in between");
        assertEquals(2L, consumer.getLastProcessedOffset(), "the consumer should have advanced past the failing message, not stalled on it");

        consumer.close();
        broker.close();
    }

    private static void testConsumerResumesFromCommittedOffset() throws InterruptedException {
        Broker broker = new Broker(Clock.systemUTC());
        broker.createTopic("events", Duration.ofMinutes(10));
        Publisher publisher = broker.createPublisher("publisher", "events");

        publisher.publish("event-1");
        publisher.publish("event-2");

        AtomicInteger firstRunCount = new AtomicInteger(0);
        Consumer consumer = broker.createConsumer("consumer", "events", msg -> firstRunCount.incrementAndGet());
        waitUntil(() -> firstRunCount.get() == 2, 2000);
        long committedOffset = consumer.getLastProcessedOffset();
        consumer.close();

        publisher.publish("event-3");
        publisher.publish("event-4");

        List<String> resumedContents = new java.util.concurrent.CopyOnWriteArrayList<>();
        Consumer resumed = broker.createConsumer("consumer-resumed", "events", msg -> resumedContents.add(msg.content()), committedOffset);
        waitUntil(() -> resumedContents.size() == 2, 2000);

        assertEquals(2, resumedContents.size(), "resumed consumer should only see the 2 new messages");
        assertTrue(resumedContents.contains("event-3") && resumedContents.contains("event-4"),
                "resumed consumer should have received exactly event-3 and event-4, not the already-committed ones");
        assertTrue(!resumedContents.contains("event-1") && !resumedContents.contains("event-2"),
                "resumed consumer must not reprocess messages already committed by the previous consumer");

        resumed.close();
        broker.close();
    }

    private static void testRetentionPurgesExpiredMessages() {
        MutableClock clock = new MutableClock(Instant.parse("2024-01-01T00:00:00Z"), ZoneOffset.UTC);
        Broker broker = new Broker(clock);
        broker.createTopic("ephemeral", Duration.ofSeconds(10));
        Publisher publisher = broker.createPublisher("publisher", "ephemeral");
        Topic topic = broker.getTopic("ephemeral");

        publisher.publish("will-expire-1");
        publisher.publish("will-expire-2");
        assertEquals(2, topic.size(), "both messages should be present immediately after publishing");

        clock.advance(Duration.ofSeconds(5));
        publisher.publish("will-survive");
        assertEquals(3, topic.size(), "all three messages present before any expire");

        clock.advance(Duration.ofSeconds(6)); // first two messages are now 11s old (> 10s retention); third is 6s old
        broker.purgeAllTopics(); // manual trigger for deterministic testing, instead of waiting on the real-time scheduler

        assertEquals(1, topic.size(), "only the still-fresh message should remain after purging");
        List<Message> remaining = topic.getMessagesAfter(-1, 10);
        assertEquals("will-survive", remaining.get(0).content(), "the surviving message should be the one published most recently");

        broker.close();
    }

    private static void testGetMessagesAfterOrderingAndBatchSize() {
        Topic topic = new Topic("test-topic", Duration.ofMinutes(10), Clock.systemUTC());
        for (int i = 0; i < 10; i++) {
            topic.publish("msg-" + i);
        }

        List<Message> firstBatch = topic.getMessagesAfter(-1, 3);
        assertEquals(3, firstBatch.size(), "batch size should be respected");
        assertEquals("msg-0", firstBatch.get(0).content(), "messages should come back in ascending offset order");
        assertEquals("msg-2", firstBatch.get(2).content(), "third message in the batch should be msg-2");

        List<Message> nextBatch = topic.getMessagesAfter(firstBatch.get(2).offset(), 100);
        assertEquals(7, nextBatch.size(), "remaining 7 messages should be returned when starting after offset 2");
        assertEquals("msg-3", nextBatch.get(0).content(), "next batch should resume immediately after the last consumed offset");
    }

    private static void testTopicNotFoundThrows() {
        Broker broker = new Broker(Clock.systemUTC());
        assertThrows(TopicNotFoundException.class, () -> broker.createPublisher("p", "does-not-exist"),
                "creating a publisher for a non-existent topic should be rejected");
        broker.close();
    }

    private static void testDuplicateTopicThrows() {
        Broker broker = new Broker(Clock.systemUTC());
        broker.createTopic("orders", Duration.ofMinutes(10));
        assertThrows(DuplicateTopicException.class, () -> broker.createTopic("orders", Duration.ofMinutes(5)),
                "creating a topic with a name that already exists should be rejected");
        broker.close();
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
