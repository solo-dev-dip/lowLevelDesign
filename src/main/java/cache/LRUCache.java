package cache;

import java.util.*;
import java.util.concurrent.locks.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Thread-safe sharded LRU cache.
 *
 * - Generic K,V
 * - Capacity is total across shards. We divide capacity roughly equally across shards.
 * - Each shard: HashMap<K, Node>, doubly-linked list for recency, ReentrantLock for thread-safety.
 *
 * Usage:
 *   LRUCache<String, String> cache = new LRUCache<>(1000, 16); // 1000 capacity, 16 shards
 *   cache.put("k","v"); cache.get("k");
 */
public class LRUCache<K, V> {

    private final int numShards;
    private final Shard<K, V>[] shards;
    private final int capacity; // total capacity across shards
    private final int perShardCap;

    @SuppressWarnings("unchecked")
    public LRUCache(int capacity, int numShards) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity > 0");
        if (numShards <= 0) throw new IllegalArgumentException("numShards > 0");
        this.capacity = capacity;
        this.numShards = numShards;
        this.perShardCap = Math.max(1, (capacity + numShards - 1) / numShards);
        this.shards = new Shard[numShards];
        for (int i = 0; i < numShards; i++) {
            shards[i] = new Shard<>(perShardCap);
        }
    }

    // convenience: single-shard
    public LRUCache(int capacity) { this(capacity, 1); }

    private int shardIndex(Object key) {
        int h = key == null ? 0 : key.hashCode();
        // spread bits & make positive
        h ^= (h >>> 16);
        return (h & 0x7fffffff) % numShards;
    }

    public V get(K key) {
        int idx = shardIndex(key);
        return shards[idx].get(key);
    }

    public void put(K key, V value) {
        int idx = shardIndex(key);
        shards[idx].put(key, value);
    }

    public boolean remove(K key) {
        int idx = shardIndex(key);
        return shards[idx].remove(key);
    }

    public int size() {
        int s = 0;
        for (Shard<K, V> sh : shards) s += sh.size();
        return s;
    }

    // ---- Shard implementation ----
    private static final class Node<K, V> {
        final K key;
        V value;
        Node<K,V> prev;
        Node<K,V> next;
        Node(K key, V value) { this.key = key; this.value = value; }
    }

    private static final class Shard<K, V> {
        private final int capacity;
        private final Map<K, Node<K,V>> map;
        private final Node<K,V> head; // dummy head (most-recent)
        private final Node<K,V> tail; // dummy tail (least-recent)
        private final ReentrantLock lock = new ReentrantLock();
        private final AtomicInteger size = new AtomicInteger(0);

        Shard(int capacity) {
            this.capacity = capacity;
            this.map = new HashMap<>(Math.max(16, capacity * 2));
            this.head = new Node<>(null, null);
            this.tail = new Node<>(null, null);
            head.next = tail; tail.prev = head;
        }

        V get(K key) {
            lock.lock();
            try {
                Node<K,V> n = map.get(key);
                if (n == null) return null;
                // Move to front (MRU)
                removeNode(n);
                addFirst(n);
                return n.value;
            } finally {
                lock.unlock();
            }
        }

        void put(K key, V value) {
            lock.lock();
            try {
                Node<K,V> n = map.get(key);
                if (n != null) {
                    n.value = value;
                    // move to front
                    removeNode(n);
                    addFirst(n);
                    return;
                }
                // insert new node
                if (size.get() >= capacity) {
                    // evict LRU (tail.prev)
                    Node<K,V> lru = tail.prev;
                    if (lru != head) {
                        removeNode(lru);
                        map.remove(lru.key);
                        size.decrementAndGet();
                    }
                }
                Node<K,V> newNode = new Node<>(key, value);
                map.put(key, newNode);
                addFirst(newNode);
                size.incrementAndGet();
            } finally {
                lock.unlock();
            }
        }

        boolean remove(K key) {
            lock.lock();
            try {
                Node<K,V> n = map.remove(key);
                if (n == null) return false;
                removeNode(n);
                size.decrementAndGet();
                return true;
            } finally {
                lock.unlock();
            }
        }

        int size() { return size.get(); }

        // helpers (assumes lock held)
        private void removeNode(Node<K,V> n) {
            n.prev.next = n.next;
            n.next.prev = n.prev;
            n.prev = null; n.next = null;
        }

        private void addFirst(Node<K,V> n) {
            n.next = head.next;
            n.prev = head;
            head.next.prev = n;
            head.next = n;
        }
    }
}

