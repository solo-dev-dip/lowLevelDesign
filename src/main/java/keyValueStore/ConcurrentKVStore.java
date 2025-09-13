package keyValueStore;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Concurrent KV store with TTL support and optional LRU eviction.
 *
 * - put(key, value, ttlMillis): ttlMillis <= 0 means no expiry.
 * - get(key): returns value or null.
 * - delete(key)
 * - ttl(key): remaining TTL in ms, -1 if no ttl, -2 if not found (Redis style)
 *
 * Implementation:
 * - store: ConcurrentHashMap<String, ValueEntry>
 * - expirations: DelayQueue<ExpiringKey>
 * - lruKeys: LinkedHashMap for capacity eviction (synchronized)
 */
public class ConcurrentKVStore<K, V> {

    private final ConcurrentHashMap<K, ValueEntry<V>> store = new ConcurrentHashMap<>();
    private final DelayQueue<ExpiringKey<K>> delayQueue = new DelayQueue<>();
    private final AtomicBoolean running = new AtomicBoolean(true);

    // LRU bookkeeping (optional)
    private final boolean useLRU;
    private final int capacity; // only used if useLRU == true
    private final LinkedHashMap<K, Boolean> lruKeys; // value unused; ordered by access

    private final Thread expiryThread;

    public ConcurrentKVStore(int capacity) {
        this.useLRU = capacity > 0;
        this.capacity = capacity;
        if (useLRU) {
            // accessOrder = true => acts as LRU
            lruKeys = new LinkedHashMap<>(16, 0.75f, true);
        } else {
            lruKeys = null;
        }

        expiryThread = new Thread(this::expireLoop, "kvstore-expiry-thread");
        expiryThread.setDaemon(true);
        expiryThread.start();
    }

    public ConcurrentKVStore() { this(0); } // no LRU by default

    // ---------- Internal classes ----------
    private static class ValueEntry<V> {
        final V value;
        final long expiryAtMillis; // <=0 means never expire

        ValueEntry(V value, long expiryAtMillis) {
            this.value = value;
            this.expiryAtMillis = expiryAtMillis;
        }

        boolean isExpired() {
            return expiryAtMillis > 0 && System.currentTimeMillis() >= expiryAtMillis;
        }
    }

    private static class ExpiringKey<K> implements Delayed {
        final K key;
        final long expiryAtMillis;

        ExpiringKey(K key, long expiryAtMillis) {
            this.key = key;
            this.expiryAtMillis = expiryAtMillis;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            long diff = expiryAtMillis - System.currentTimeMillis();
            return unit.convert(diff, TimeUnit.MILLISECONDS);
        }

        @Override
        @SuppressWarnings("unchecked")
        public int compareTo(Delayed o) {
            long other = ((ExpiringKey<K>) o).expiryAtMillis;
            return Long.compare(this.expiryAtMillis, other);
        }

        @Override public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof ExpiringKey)) return false;
            ExpiringKey<?> that = (ExpiringKey<?>) o;
            return expiryAtMillis == that.expiryAtMillis && Objects.equals(key, that.key);
        }

        @Override public int hashCode() {
            return Objects.hash(key, expiryAtMillis);
        }
    }

    // ---------- Core APIs ----------

    /**
     * Put key with optional TTL (ms). ttlMillis <= 0 => persistent (no TTL)
     */
    public void put(K key, V value, long ttlMillis) {
        long expiryAt = ttlMillis > 0 ? System.currentTimeMillis() + ttlMillis : -1L;
        ValueEntry<V> entry = new ValueEntry<>(value, expiryAt);
        store.put(key, entry);

        // LRU bookkeeping
        if (useLRU) {
            synchronized (lruKeys) {
                lruKeys.put(key, Boolean.TRUE); // accessOrder will move it to tail
                // evict if over capacity
                while (lruKeys.size() > capacity) {
                    Iterator<Map.Entry<K, Boolean>> it = lruKeys.entrySet().iterator();
                    if (!it.hasNext()) break;
                    K eldest = it.next().getKey();
                    it.remove();
                    store.remove(eldest);
                }
            }
        }

        // TTL bookkeeping
        if (expiryAt > 0) {
            delayQueue.put(new ExpiringKey<>(key, expiryAt));
        }
    }

    /**
     * Put without TTL (persistent)
     */
    public void put(K key, V value) { put(key, value, -1L); }

    /**
     * Get value; returns null if missing or expired.
     */
    public V get(K key) {
        ValueEntry<V> e = store.get(key);
        if (e == null) return null;
        if (e.isExpired()) {
            // cleanup lazily if race with expiry thread
            store.remove(key, e);
            if (useLRU) {
                synchronized (lruKeys) { lruKeys.remove(key); }
            }
            return null;
        }
        // update LRU position
        if (useLRU) {
            synchronized (lruKeys) { lruKeys.get(key); } // access to reorder
        }
        return e.value;
    }

    /**
     * Delete key explicitly.
     * @return true if removed
     */
    public boolean delete(K key) {
        ValueEntry<V> removed = store.remove(key);
        if (useLRU) {
            synchronized (lruKeys) { lruKeys.remove(key); }
        }
        return removed != null;
    }

    /**
     * Get TTL remaining in ms:
     * - -2 => key doesn't exist
     * - -1 => key exists but no TTL
     * - >=0 => ms left
     */
    public long ttl(K key) {
        ValueEntry<V> e = store.get(key);
        if (e == null) return -2L;
        if (e.expiryAtMillis <= 0) return -1L;
        long remain = e.expiryAtMillis - System.currentTimeMillis();
        return remain < 0 ? -2L : remain;
    }

    public int size() { return store.size(); }

    public Set<K> keys() { return Collections.unmodifiableSet(store.keySet()); }

    public void clear() {
        store.clear();
        delayQueue.clear();
        if (useLRU) {
            synchronized (lruKeys) { lruKeys.clear(); }
        }
    }

    public void shutdown() {
        running.set(false);
        expiryThread.interrupt();
    }

    // ---------- Expiry loop ----------
    private void expireLoop() {
        while (running.get()) {
            try {
                ExpiringKey<K> ek = delayQueue.take(); // blocks until next expiry
                // best-effort removal: only remove if still expired and matches entry
                ValueEntry<V> current = store.get(ek.key);
                if (current != null && current.expiryAtMillis > 0 && current.expiryAtMillis <= ek.expiryAtMillis) {
                    store.remove(ek.key, current);
                    if (useLRU) {
                        synchronized (lruKeys) { lruKeys.remove(ek.key); }
                    }
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            } catch (Throwable t) {
                // swallow unexpected to keep thread alive; in prod log the error.
                t.printStackTrace();
            }
        }
    }

    // ---------- For debug/demo ----------
    public void dumpState() {
        System.out.println("STORE SIZE: " + store.size());
        for (Map.Entry<K, ValueEntry<V>> e : store.entrySet()) {
            System.out.println("K=" + e.getKey() + " V=" + e.getValue().value + " expireAt=" + e.getValue().expiryAtMillis);
        }
        if (useLRU) {
            synchronized (lruKeys) {
                System.out.println("LRU order (eldest -> newest): " + lruKeys.keySet());
            }
        }
    }

    // ---------- Demo ----------
    public static void main(String[] args) throws Exception {
        ConcurrentKVStore<String, String> kv = new ConcurrentKVStore<>(3); // capacity 3 for LRU
        kv.put("a", "1", 5000); // expires in 5s
        kv.put("b", "2");
        kv.put("c", "3");
        kv.put("d", "4"); // causes LRU eviction (capacity 3) -> eldest "a" or "b" depending on access

        System.out.println("size after puts: " + kv.size());
        System.out.println("get b: " + kv.get("b")); // touches b
        kv.put("e", "5");
        System.out.println("After evictions:");
        kv.dumpState();

        System.out.println("sleep 6s to let expirations happen...");
        Thread.sleep(6000);
        System.out.println("After sleep:");
        kv.dumpState();

        kv.shutdown();
    }
}
