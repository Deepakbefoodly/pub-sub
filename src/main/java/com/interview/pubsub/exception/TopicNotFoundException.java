package com.interview.pubsub.exception;

/** Thrown when a publisher or consumer references a topic that hasn't been created. */
public class TopicNotFoundException extends PubSubException {
    public TopicNotFoundException(String topicName) {
        super("No topic exists with name: " + topicName);
    }
}
