package com.interview.pubsub.core;

import com.interview.pubsub.model.Message;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A named message channel. Messages are stored in a ConcurrentSkipListMap
 * keyed by a monotonically increasing offset, which gives us three things
 * for free:
 *  - O(log n) thread-safe insert (multiple publishers can publish in
 *    parallel; offsets are assigned atomically via an AtomicLong so no two
 *    publishers ever get the same offset, and none are skipped or reused).
 *  - O(log n) "give me everything after offset X" via tailMap() -- this is
 *    exactly what each independent consumer needs to resume from its own
 *    position, and it naturally tolerates gaps: if messages between a
 *    consumer's last-read offset and the current tail were purged by
 *    retention, tailMap() simply returns whatever remains. That's the
 *    intended behavior of retention (older data becomes unavailable), not
 *    a bug to work around.
 *  - Retention purging (remove the oldest entries once they're past their
 *    retention window) without disturbing offset numbering for anything
 *    still present.
 */
public class Topic {

    private final String name;
    private final Duration retentionPeriod;
    private final Clock clock;
    private final ConcurrentSkipListMap<Long, Message> messagesByOffset = new ConcurrentSkipListMap<>();
    private final AtomicLong nextOffset = new AtomicLong(0);

    public Topic(String name, Duration retentionPeriod, Clock clock) {
        this.name = name;
        this.retentionPeriod = retentionPeriod;
        this.clock = clock;
    }

    public String getName() {
        return name;
    }

    /** Appends a message and returns its assigned offset. Safe to call from multiple threads concurrently. */
    public long publish(String content) {
        long offset = nextOffset.getAndIncrement();
        Message message = new Message(offset, content, Instant.now(clock));
        messagesByOffset.put(offset, message);
        return message.offset();
    }

    /**
     * Returns up to {@code maxBatchSize} messages with offset strictly
     * greater than {@code afterOffset}, in ascending offset order.
     */
    public List<Message> getMessagesAfter(long afterOffset, int maxBatchSize) {
        Map<Long, Message> tail = messagesByOffset.tailMap(afterOffset + 1, true);
        List<Message> batch = new ArrayList<>(Math.min(maxBatchSize, tail.size()));
        for (Message message : tail.values()) {
            if (batch.size() >= maxBatchSize) {
                break;
            }
            batch.add(message);
        }
        return batch;
    }

    /** @return the offset of the most recently published message, or -1 if the topic is empty. */
    public long getLatestOffset() {
        Map.Entry<Long, Message> last = messagesByOffset.lastEntry();
        return last == null ? -1 : last.getKey();
    }

    public int size() {
        return messagesByOffset.size();
    }

    /**
     * Removes every message whose age exceeds this topic's retention
     * period, as of "now" per the injected clock. Safe to call concurrently
     * with publish()/getMessagesAfter() -- ConcurrentSkipListMap iterators
     * are weakly consistent, so removing entries mid-iteration here never
     * throws ConcurrentModificationException and never blocks readers/writers.
     */
    public void purgeExpired() {
        Instant now = Instant.now(clock);
        Iterator<Map.Entry<Long, Message>> iterator = messagesByOffset.entrySet().iterator();
        while (iterator.hasNext()) {
            Message message = iterator.next().getValue();
            if (Duration.between(message.publishedAt(), now).compareTo(retentionPeriod) > 0) {
                iterator.remove();
            }
        }
    }
}
