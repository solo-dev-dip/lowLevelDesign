package autoComplete;

import java.util.*;
import java.util.concurrent.locks.*;

/**
 * Autocomplete system using Trie + per-node top-k sets.
 *
 * - stores frequencies for words
 * - on insert/update, updates per-node top suggestions (bounded)
 * - topK(prefix, k) returns up to k words with highest frequency (tie-break lexicographically)
 */
public class AutoComplete {

    // how many suggestions to keep at each node (should be >= expected k)
    private final int suggestionsPerNode;

    // global map of frequency for words
    private final Map<String, Integer> freqMap = new HashMap<>();

    // root of trie
    private final TrieNode root = new TrieNode();

    // read-write lock for thread-safety (coarse-grained)
    private final ReadWriteLock rw = new ReentrantReadWriteLock();

    public AutoComplete(int suggestionsPerNode) {
        if (suggestionsPerNode <= 0) throw new IllegalArgumentException("must be >0");
        this.suggestionsPerNode = suggestionsPerNode;
    }

    // Trie node
    private static class TrieNode {
        final Map<Character, TrieNode> children = new HashMap<>();
        boolean isWord = false;
        String word = null; // set for terminal nodes
        // Top suggestions stored as a TreeSet with custom comparator
        // We maintain highest freq first; for equal freq, lexicographically smaller first.
        final TreeSet<Suggestion> top = new TreeSet<>();
    }

    // small helper wrapper to store word&freq for ordering
    private static class Suggestion implements Comparable<Suggestion> {
        final String word;
        final int freq;

        Suggestion(String word, int freq) { this.word = word; this.freq = freq; }

        @Override
        public int compareTo(Suggestion o) {
            if (this.freq != o.freq) return Integer.compare(o.freq, this.freq); // desc freq
            int cmp = this.word.compareTo(o.word);
            if (cmp != 0) return cmp;
            return 0;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) return true;
            if (!(obj instanceof Suggestion)) return false;
            return word.equals(((Suggestion) obj).word) && freq == ((Suggestion) obj).freq;
        }

        @Override
        public int hashCode() {
            return Objects.hash(word, freq);
        }
    }

    /**
     * Insert word with frequency increment `delta`.
     * If word is new, delta is initial frequency (e.g., 1).
     */
    public void insert(String word, int delta) {
        if (word == null || word.isEmpty() || delta <= 0) return;
        rw.writeLock().lock();
        try {
            int newFreq = freqMap.getOrDefault(word, 0) + delta;
            freqMap.put(word, newFreq);

            TrieNode node = root;
            // walk and update top sets
            for (char c : word.toCharArray()) {
                node = node.children.computeIfAbsent(c, ch -> new TrieNode());
                // update node.top set with new freq for word
                updateTopSet(node, word, newFreq);
            }
            // mark terminal
            node.isWord = true;
            node.word = word;
            // also update terminal node top (already done in loop)
        } finally {
            rw.writeLock().unlock();
        }
    }

    // convenience: increment by 1
    public void insert(String word) { insert(word, 1); }

    // update the node.top TreeSet to reflect new freq for `word`.
    // We keep a bounded size of suggestionsPerNode.
    private void updateTopSet(TrieNode node, String word, int newFreq) {
        // remove any old suggestion for same word (freq might differ)
        // Since Suggestion includes freq in equals/hash, we need to find any existing entry.
        // We'll search and remove by linear scan on top set (size small).
        Suggestion toRemove = null;
        for (Suggestion s : node.top) {
            if (s.word.equals(word)) { toRemove = s; break; }
        }
        if (toRemove != null) node.top.remove(toRemove);

        // add the updated suggestion
        node.top.add(new Suggestion(word, newFreq));

        // if too many suggestions, remove last (lowest ranked)
        if (node.top.size() > suggestionsPerNode) {
            // TreeSet is ordered highest-first; last() is worst suggestion
            node.top.pollLast();
        }
    }

    /**
     * Return up to k suggestions for given prefix.
     */
    public List<String> topK(String prefix, int k) {
        if (prefix == null) prefix = "";
        rw.readLock().lock();
        try {
            TrieNode node = root;
            for (char c : prefix.toCharArray()) {
                node = node.children.get(c);
                if (node == null) return Collections.emptyList();
            }
            // node.top is a TreeSet highest-first. Extract first k.
            List<String> res = new ArrayList<>(Math.min(k, node.top.size()));
            int i = 0;
            for (Suggestion s : node.top) {
                if (i++ >= k) break;
                res.add(s.word);
            }
            return res;
        } finally {
            rw.readLock().unlock();
        }
    }

    /**
     * Remove a word entirely (optional).
     */
    public void remove(String word) {
        if (word == null || word.isEmpty()) return;
        rw.writeLock().lock();
        try {
            if (!freqMap.containsKey(word)) return;
            freqMap.remove(word);

            // Walk path and remove word from top sets; also prune nodes if needed
            Deque<TrieNode> stack = new ArrayDeque<>();
            TrieNode node = root;
            stack.push(node);
            for (char c : word.toCharArray()) {
                node = node.children.get(c);
                if (node == null) return; // nothing to remove
                stack.push(node);
            }
            // remove word flag from terminal
            TrieNode terminal = stack.peek();
            terminal.isWord = false;
            terminal.word = null;

            // remove from top sets and prune nodes bottom-up
            while (!stack.isEmpty()) {
                TrieNode cur = stack.pop();
                // remove any Suggestion entry for word (scan — small set)
                Suggestion rem = null;
                for (Suggestion s : cur.top) {
                    if (s.word.equals(word)) { rem = s; break; }
                }
                if (rem != null) cur.top.remove(rem);

                // if node has no children and not a word, we could prune parent link (optional)
                if (cur != root && cur.children.isEmpty() && !cur.isWord && cur.top.isEmpty()) {
                    if (!stack.isEmpty()) {
                        TrieNode parent = stack.peek();
                        // find which char mapped to cur and remove (costly to scan; interviewer may accept storing parent pointer or char in node)
                        parent.children.values().removeIf(v -> v == cur);
                    }
                } else {
                    // no need to continue pruning if current node still useful
                }
            }
        } finally {
            rw.writeLock().unlock();
        }
    }

    // debug helper
    public void dumpStats() {
        rw.readLock().lock();
        try {
            System.out.println("Total words indexed: " + freqMap.size());
        } finally {
            rw.readLock().unlock();
        }
    }

    // ---------- simple demo ----------
    public static void main(String[] args) {
        AutoComplete ac = new AutoComplete(5); // keep top-5 per node
        ac.insert("apple");
        ac.insert("app");
        ac.insert("applet", 2);
        ac.insert("application", 3);
        ac.insert("apply", 2);
        ac.insert("banana", 7);
        ac.insert("band", 2);
        ac.insert("bandana", 1);

        System.out.println("top 3 for prefix 'app': " + ac.topK("app", 3));
        System.out.println("top 3 for prefix 'ban': " + ac.topK("ban", 3));

        // increase frequency for "app"
        ac.insert("app", 5);
        System.out.println("after boosting 'app': top 3 for 'app': " + ac.topK("app", 3));
    }
}

