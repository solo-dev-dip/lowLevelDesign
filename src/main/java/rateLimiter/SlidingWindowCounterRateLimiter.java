package rateLimiter;

import java.util.ArrayDeque;
import java.util.Deque;
//✅ Pros: Lower memory than log, smoother than fixed window.
//❌ Cons: Still approximate.
public class SlidingWindowCounterRateLimiter {
    private final int maxRequests;
    private final long windowSize;
    private long windowStart;
    private int currentCount = 0;
    private int previousCount = 0;

    SlidingWindowCounterRateLimiter(int maxRequests, long windowSize) {
        this.maxRequests = maxRequests;
        this.windowSize = windowSize;
        this.windowStart = System.currentTimeMillis();
    }

    public synchronized boolean allowRequest() {
        long now = System.currentTimeMillis();
        long elapsed = now - windowStart;
        int windowsPassed = (int) (elapsed/windowSize);
        if(windowsPassed>0){
            if(windowsPassed == 1){
                previousCount = currentCount;
                windowStart += windowSize;
            } else {
                windowStart = now;
                previousCount = 0;
            }
            currentCount = 0;
        }
        double weight = (double) (now - windowStart)/windowSize;
        double effectiveCount = currentCount + previousCount*(1-weight);
        if(effectiveCount<maxRequests){
            currentCount++;
            return true;
        }
        return false;
    }
}

