package rateLimiter;
//✅ Pros: Smooth traffic shaping, allows bursts up to capacity.
//❌ Cons: More complex than counters.
public class TokenBucketRateLimiter {
    private final int refillRatePerSec;
    private final int capacity;
    private double tokens;
    private long lastRefillTimestamp;


    TokenBucketRateLimiter(int capacity, int refillRatePerSec) {
        this.capacity = capacity;
        this.refillRatePerSec = refillRatePerSec;
        this.tokens = capacity;
        lastRefillTimestamp = System.currentTimeMillis();
    }

    public synchronized boolean allowRequest() {
        refill();
        if (tokens > 0) {
            tokens -= 1;
            return true;
        }
        return false;
    }

    private void refill() {
        long now = System.currentTimeMillis();
        double refillTokens = (now - lastRefillTimestamp) / 1000.0 * refillRatePerSec;
        tokens = Math.min(capacity, tokens + refillTokens);
        lastRefillTimestamp = now;
    }
}
