package rateLimiter;

import java.util.concurrent.atomic.AtomicInteger;

//✅ Pros: Simple, low memory.
//❌ Cons: Bursty — allows N requests at end of one window and N again at start of next.
public class FixedWindowRateLimiter {
    private int maxRequests;
    private long windowSize;
    private AtomicInteger count = new AtomicInteger(0);
    private long startTime;
    FixedWindowRateLimiter(int maxRequests, long windowSize) {
        this.maxRequests = maxRequests;
        this.windowSize = windowSize;
        this.startTime = System.currentTimeMillis();
    }

    public synchronized boolean allowRequest() {
        long now = System.currentTimeMillis();
        if (now-startTime>=windowSize){
            startTime = now;
            count.set(0);
        }
        if (count.incrementAndGet()<=maxRequests){
            return true;
        }
        return false;
    }
}
