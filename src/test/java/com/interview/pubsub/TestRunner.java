package com.interview.pubsub;

public final class TestRunner {

    private static int passed = 0;
    private static int failed = 0;

    private TestRunner() {
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    public static void run(String testName, ThrowingRunnable test) {
        try {
            test.run();
            passed++;
            System.out.println("[PASS] " + testName);
        } catch (AssertionError | Exception e) {
            failed++;
            System.out.println("[FAIL] " + testName + " -> " + e);
        }
    }

    public static void assertEquals(Object expected, Object actual, String message) {
        if (!java.util.Objects.equals(expected, actual)) {
            throw new AssertionError(message + " | expected=" + expected + " actual=" + actual);
        }
    }

    public static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    public static void assertThrows(Class<? extends Throwable> expectedType, Runnable action, String message) {
        try {
            action.run();
        } catch (Throwable t) {
            if (expectedType.isInstance(t)) {
                return;
            }
            throw new AssertionError(message + " | wrong exception type: " + t.getClass());
        }
        throw new AssertionError(message + " | expected " + expectedType.getSimpleName() + " but nothing was thrown");
    }

    public static void printSummary() {
        System.out.println();
        System.out.println(passed + " passed, " + failed + " failed");
    }
}
