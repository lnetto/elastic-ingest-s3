package co.elastic.s3http;

/**
 * Bounds what requests hold on the heap at once, in bytes and in number. Nothing waits for room: a request that
 * does not fit is answered instead (503 SlowDown, or without the delay it asked for).
 */
final class Budget {

    private final long maxBytes;
    private final int maxCount;
    private long bytes;
    private int count;

    Budget(long maxBytes, int maxCount) {
        this.maxBytes = maxBytes;
        this.maxCount = maxCount;
    }

    /** Whether {@code n} more bytes fit; if so they are held until {@link #release}. */
    synchronized boolean tryAcquire(long n) {
        // on its own a request always fits, however small the heap: it could never be served otherwise
        if (count >= maxCount || (count > 0 && bytes + n > maxBytes)) {
            return false;
        }
        count++;
        bytes += n;
        return true;
    }

    synchronized void release(long n) {
        count--;
        bytes -= n;
    }
}
