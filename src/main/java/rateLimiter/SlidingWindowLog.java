package rateLimiter;

import java.util.ArrayDeque;
import java.util.Deque;
//✅ Pros: Accurate, smooth limiting.
//❌ Cons: High memory if requests are frequent (stores timestamps).
public class SlidingWindowLog {
    private final int maxRequests;
    private final long windowSize;
    private final Deque<Long> logs = new ArrayDeque<>();

    SlidingWindowLog(int maxRequests, long windowSize) {
        this.maxRequests = maxRequests;
        this.windowSize = windowSize;
    }

    public synchronized boolean allowRequest() {
        long now = System.currentTimeMillis();
        while (!logs.isEmpty() && (now - logs.peekFirst()) >= windowSize) {
            logs.pollLast();
        }
        if (logs.size() < maxRequests) {
            logs.addFirst(now);
            return true;
        }
        return false;
    }
}
