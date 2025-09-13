package rateLimiter;

import java.util.ArrayDeque;
import java.util.Queue;
//✅ Pros: Prevents bursts completely (requests go out at steady rate).
//❌ Cons: Adds latency, can reject bursts that might otherwise be safe.
public class LeakyBucketRateLimiter {
    private final int capacity;
    private final int leakRatePerSec;
    private final Queue<Long> queue = new ArrayDeque<>();
    private long lastLeakTime;
    LeakyBucketRateLimiter(int capacity, int leakRatePerSec){
        this.capacity = capacity;
        this.leakRatePerSec = leakRatePerSec;
        lastLeakTime = System.currentTimeMillis();
    }
    public synchronized boolean allowRequest(){
        leak();
        if (queue.size()<capacity){
            queue.offer(System.currentTimeMillis());
            return true;
        }
        return false;
    }

    private void leak(){
        long now = System.currentTimeMillis();
        long leaked = (now - lastLeakTime)/1000 * leakRatePerSec;
        while(leaked-->0 && !queue.isEmpty()){
            queue.poll();
        }
        if (leaked>0){
            lastLeakTime = now;
        }
    }
}
