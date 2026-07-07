package com.interview.pubsub.consumer;

import com.interview.pubsub.core.MessageListener;
import com.interview.pubsub.core.Topic;
import com.interview.pubsub.model.Message;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A named consumer of a single topic. Each Consumer owns its own background
 * thread and its own offset -- this is what lets multiple consumers read
 * the same topic independently, at their own pace, without one slow or
 * failing consumer affecting another (they never share any mutable state
 * with each other; each only talks to the shared, thread-safe Topic).
 */
public class Consumer implements AutoCloseable {

    /** Start reading from the very first message still retained by the topic. */
    public static final long OFFSET_EARLIEST = -1L;

    private static final int BATCH_SIZE = 50;
    private static final long POLL_INTERVAL_MS = 50;

    private final String id;
    private final Topic topic;
    private final MessageListener listener;
    private volatile long lastProcessedOffset;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread pollingThread;

    /**
     * @param startAfterOffset the offset of the last message this consumer
     *                         has already processed (use OFFSET_EARLIEST for
     *                         a brand-new consumer, or a previously
     *                         committed offset to resume where it left off).
     */
    public Consumer(String id, Topic topic, MessageListener listener, long startAfterOffset) {
        this.id = id;
        this.topic = topic;
        this.listener = listener;
        this.lastProcessedOffset = startAfterOffset;
        this.pollingThread = new Thread(this::consumeLoop, "consumer-" + id);
        this.pollingThread.setDaemon(true);
        this.pollingThread.start();
    }

    private void consumeLoop() {
        while (running.get()) {
            List<Message> batch = topic.getMessagesAfter(lastProcessedOffset, BATCH_SIZE);
            if (batch.isEmpty()) {
                sleepQuietly();
                continue;
            }
            for (Message message : batch) {
                if (!running.get()) {
                    return;
                }
                deliver(message);
                lastProcessedOffset = message.offset();
            }
        }
    }

    /**
     * Invokes the listener for one message. A failing listener is caught
     * here and logged -- it must never crash this consumer's thread (which
     * would silently stop all future delivery to it) or propagate anywhere
     * that could affect the topic or other consumers.
     */
    private void deliver(Message message) {
        try {
            listener.onMessage(message);
        } catch (Exception e) {
            System.err.println("[consumer:" + id + "] failed processing offset "
                    + message.offset() + ": " + e.getMessage());
        }
    }

    private void sleepQuietly() {
        try {
            Thread.sleep(POLL_INTERVAL_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running.set(false);
        }
    }

    /** The offset of the last message this consumer has finished processing (successfully or not). */
    public long getLastProcessedOffset() {
        return lastProcessedOffset;
    }

    public String getId() {
        return id;
    }

    /** Stops polling. Safe to call multiple times. */
    @Override
    public void close() {
        running.set(false);
        pollingThread.interrupt();
    }
}
