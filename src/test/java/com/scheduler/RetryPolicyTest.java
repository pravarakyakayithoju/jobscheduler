package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;

import org.junit.jupiter.api.Test;

class RetryPolicyTest {

    @Test
    void backoffDoublesEachTime() {
        RetryPolicy policy = RetryPolicy.exponential(5, Duration.ofMillis(100));
        assertEquals(Duration.ofMillis(100), policy.backoffAfter(1));
        assertEquals(Duration.ofMillis(200), policy.backoffAfter(2));
        assertEquals(Duration.ofMillis(400), policy.backoffAfter(3));
    }

    @Test
    void backoffIsCappedAndNeverOverflows() {
        RetryPolicy policy = new RetryPolicy(100, Duration.ofSeconds(1), 3.0, Duration.ofSeconds(30));
        assertEquals(Duration.ofSeconds(30), policy.backoffAfter(10));
        assertEquals(Duration.ofSeconds(30), policy.backoffAfter(1_000));
    }

    @Test
    void noneMeansASingleAttempt() {
        assertEquals(1, RetryPolicy.none().maxAttempts());
    }

    @Test
    void rejectsNonsense() {
        assertThrows(IllegalArgumentException.class, () -> RetryPolicy.exponential(0, Duration.ofMillis(1)));
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(3, Duration.ofMillis(-1), 2.0, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(3, Duration.ofMillis(10), 0.5, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(3, Duration.ofSeconds(10), 2.0, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> RetryPolicy.none().backoffAfter(0));
    }
}
