package com.interview.pubsub.broker;

import com.interview.pubsub.consumer.Consumer;
import com.interview.pubsub.core.MessageListener;
import com.interview.pubsub.core.Topic;
import com.interview.pubsub.exception.DuplicateTopicException;
import com.interview.pubsub.exception.TopicNotFoundException;
import com.interview.pubsub.publisher.Publisher;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The library's entry point. A driver application creates one Broker,
 * creates topics on it, and gets Publishers/Consumers for those topics from
 * it. One shared background thread purges expired messages across every
 * topic on a fixed interval, rather than one thread per topic -- retention
 * cleanup isn't latency-sensitive, so there's no reason to pay a thread per
 * topic for it.
 */
public class Broker implements AutoCloseable {

    private static final long PURGE_INTERVAL_MS = 200;

    private final Map<String, Topic> topicsByName = new ConcurrentHashMap<>();
    private final Clock clock;
    private final ScheduledExecutorService purgeScheduler;

    public Broker(Clock clock) {
        this.clock = clock;
        this.purgeScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "pubsub-retention-purger");
            thread.setDaemon(true);
            return thread;
        });
        this.purgeScheduler.scheduleAtFixedRate(
                this::purgeAllTopics, PURGE_INTERVAL_MS, PURGE_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public Topic createTopic(String name, Duration retentionPeriod) {
        Topic topic = new Topic(name, retentionPeriod, clock);
        Topic existing = topicsByName.putIfAbsent(name, topic);
        if (existing != null) {
            throw new DuplicateTopicException(name);
        }
        return topic;
    }

    public Topic getTopic(String name) {
        Topic topic = topicsByName.get(name);
        if (topic == null) {
            throw new TopicNotFoundException(name);
        }
        return topic;
    }

    public Publisher createPublisher(String publisherId, String topicName) {
        return new Publisher(publisherId, getTopic(topicName));
    }

    public Consumer createConsumer(String consumerId, String topicName, MessageListener listener) {
        return createConsumer(consumerId, topicName, listener, Consumer.OFFSET_EARLIEST);
    }

    public Consumer createConsumer(String consumerId, String topicName, MessageListener listener, long startAfterOffset) {
        return new Consumer(consumerId, getTopic(topicName), listener, startAfterOffset);
    }

    /** Manually triggers a purge cycle across all topics immediately (also used directly by tests for determinism). */
    public void purgeAllTopics() {
        topicsByName.values().forEach(Topic::purgeExpired);
    }

    @Override
    public void close() {
        purgeScheduler.shutdownNow();
    }
}
