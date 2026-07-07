package com.interview.pubsub.core;

import com.interview.pubsub.model.Message;

/**
 * Callback a Consumer invokes for every message it reads. Declared to throw
 * Exception so listener implementations don't need their own try/catch for
 * checked exceptions -- the Consumer's poll loop is responsible for catching
 * and handling failures gracefully (see Consumer#consumeLoop).
 */
@FunctionalInterface
public interface MessageListener {
    void onMessage(Message message) throws Exception;
}
