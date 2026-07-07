package com.interview.pubsub.exception;

/** Base, unchecked exception type for all pub-sub library errors. */
public class PubSubException extends RuntimeException {
    public PubSubException(String message) {
        super(message);
    }
}
