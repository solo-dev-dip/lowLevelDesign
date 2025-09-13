package rateLimiter;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class TestRateLimiter {
    Map<String, TokenBucketRateLimiter> map;

    TestRateLimiter(){
        this.map = new ConcurrentHashMap<>();
    }
}
