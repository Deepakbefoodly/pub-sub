package com.interview.pubsub.publisher;

import com.interview.pubsub.core.Topic;

/**
 * A named publisher for a single topic. Kept deliberately thin: all the
 * thread-safety and offset-assignment logic lives in Topic, so multiple
 * Publisher instances (even across threads) publishing to the same Topic
 * concurrently is automatically safe -- there's nothing for Publisher
 * itself to get wrong.
 */
public class Publisher {

    private final String id;
    private final Topic topic;

    public Publisher(String id, Topic topic) {
        this.id = id;
        this.topic = topic;
    }

    public String getId() {
        return id;
    }

    /** @return the offset assigned to this message. */
    public long publish(String content) {
        return topic.publish(content);
    }
}
