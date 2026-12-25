package co.elastic.s3http;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.function.BiConsumer;

/** Shared state for the REST handler: accepted access keys and buckets, the indexer, multipart uploads, the executor. */
final class S3Service {

    /** Most answers held back at once; each is a connection kept open and a scheduled task. */
    static final int MAX_DELAYED = 1000;

    final AccessKeys accessKeys = new AccessKeys();
    final TrustedProxies trustedProxies = new TrustedProxies();
    final S3Indexer indexer;
    final Multipart multipart;
    private final ThreadPool threadPool;
    private final String nodeName;
    private volatile Set<String> buckets;
    private volatile TimeValue retryDelay;
    /**
     * Answers held back for s3.retry_delay, and the request bodies held with them: bounded, or whoever knows an
     * access key id could park bodies on the heap with wrong signatures, as fast as they can be sent.
     */
    private final Budget delayed = new Budget(Runtime.getRuntime().maxMemory() / 8, MAX_DELAYED);

    S3Service(Settings settings, ThreadPool threadPool, S3Indexer indexer, Multipart multipart) {
        this.indexer = indexer;
        this.multipart = multipart;
        this.threadPool = threadPool;
        this.nodeName = settings.get("node.name");
        accessKeys.set(S3HttpSettings.ACCESS_KEYS.get(settings));
        accessKeys.setScopes(S3HttpSettings.ACCESS_KEY_BUCKETS.get(settings));
        trustedProxies.set(S3HttpSettings.TRUSTED_PROXIES.get(settings));
        setBuckets(S3HttpSettings.BUCKETS.get(settings));
        this.retryDelay = S3HttpSettings.RETRY_DELAY.get(settings);
    }

    void setRetryDelay(TimeValue retryDelay) {
        this.retryDelay = retryDelay;
    }

    /**
     * Runs {@code r} after s3.retry_delay, without holding a thread meanwhile; at once when too many answers are
     * already waiting. {@code bytes} is the request's body, which Elasticsearch keeps until it is answered.
     */
    void afterRetryDelay(long bytes, Runnable r) {
        delay(delayed, bytes, retryDelay, r, (task, d) -> threadPool.schedule(task, d, threadPool.generic()));
    }

    static void delay(Budget held, long bytes, TimeValue d, Runnable r, BiConsumer<Runnable, TimeValue> schedule) {
        if (d.millis() <= 0 || held.tryAcquire(bytes) == false) {
            r.run();
            return;
        }
        try {
            schedule.accept(() -> {
                held.release(bytes);
                r.run();
            }, d);
        } catch (RuntimeException e) {
            held.release(bytes);
            throw e;
        }
    }

    void setBuckets(List<String> buckets) {
        this.buckets = Set.copyOf(buckets);
    }

    boolean bucketAllowed(String bucket) {
        Set<String> b = buckets;
        return b.isEmpty() || b.contains(bucket);
    }

    /**
     * Why {@code key} may not use {@code bucket}, or null. Only asked once the signature is verified, so the
     * answer tells nothing to someone without the secret. A key limited to other buckets is denied whether the
     * bucket exists or not: it does not learn which do.
     */
    S3Error refusal(AccessKeys.Key key, String bucket) {
        if (accessKeys.bucketAllowed(key, bucket) == false) {
            return new S3Error(403, "AccessDenied", "Access Denied");
        }
        return bucketAllowed(bucket) ? null : new S3Error(404, "NoSuchBucket", "The specified bucket does not exist");
    }

    /** Decoding, the (blocking) bulk calls and multipart bookkeeping run here, never on a network thread. */
    Executor generic() {
        return threadPool.generic();
    }

    String nodeName() {
        return nodeName;
    }
}
