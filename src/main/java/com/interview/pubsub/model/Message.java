package com.interview.pubsub.model;

import java.time.Instant;
import java.util.Objects;

/**
 * An immutable message as stored in a Topic. The offset is assigned by the
 * Topic at publish time (never by the publisher), which is what guarantees
 * offsets are unique and monotonically increasing even when multiple
 * publishers publish in parallel.
 */
public record Message(long offset, String content, Instant publishedAt) {

    public Message {
        Objects.requireNonNull(publishedAt, "publishedAt cannot be null");
        if (content == null || content.isBlank()) {
            throw new IllegalArgumentException("Message content cannot be null or blank");
        }
    }
}
