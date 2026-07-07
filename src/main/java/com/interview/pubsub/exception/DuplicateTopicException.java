package com.interview.pubsub.exception;

/** Thrown when creating a topic name that already exists. */
public class DuplicateTopicException extends PubSubException {
    public DuplicateTopicException(String topicName) {
        super("Topic already exists with name: " + topicName);
    }
}
