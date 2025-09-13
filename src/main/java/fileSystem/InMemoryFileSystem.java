package fileSystem;

import java.util.*;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * In-memory hierarchical file system with:
 * - mkdir
 * - addFile(path, filename, size)
 * - readFile(path, filename)
 * - deleteFile(path, filename)
 * - ls(path)
 * - getSize(path)  // O(1) per node because we maintain totalSize
 * - topNDirectories(k)  // returns top-K directories by totalSize
 * <p>
 * Thread-safety: global ReadWriteLock for simplicity.
 */
public class InMemoryFileSystem {

    // ---------- FileSystem fields ----------
    private final DirNode root;
    private final ReadWriteLock rw = new ReentrantReadWriteLock();
    // For quick path lookup and top-K handling
    private final Map<String, DirNode> pathToNode = new HashMap<>();
    // TreeSet sorted by (totalSize desc, path asc) - keep unique via path tie-break
    private final TreeSet<DirNode> dirSortedSet = new TreeSet<>((a, b) -> {
        int cmp = Long.compare(b.totalSize, a.totalSize); // desc
        if (cmp != 0) return cmp;
        return a.fullPath().compareTo(b.fullPath());
    });
    public InMemoryFileSystem() {
        this.root = new DirNode("", null);
        pathToNode.put("/", root);
        dirSortedSet.add(root);
    }

    // ---------- Main for a quick demo ----------
    public static void main(String[] args) {
        InMemoryFileSystem fs = new InMemoryFileSystem();
        fs.mkdir("/a/b");
        fs.addFile("/a", "file1.txt", 100);
        fs.addFile("/a/b", "file2.txt", 200);
        fs.addFile("/a/b", "file3.txt", 50);
        fs.mkdir("/c");
        fs.addFile("/c", "c1", 500);
        System.out.println(fs.ls("/")); // [a, c]
        System.out.println(fs.ls("/a")); // [b, file1.txt]
        System.out.println("/a size = " + fs.getSize("/a")); // 350
        System.out.println("/ size = " + fs.getSize("/")); // 850
        System.out.println("Top 2 dirs: " + fs.topNDirectories(2));
        fs.deleteFile("/c", "c1");
        System.out.println("/ size after deleting c1 = " + fs.getSize("/"));
        System.out.println("Top 2 dirs after delete: " + fs.topNDirectories(2));
    }

    // ---------- Helper: normalize path (returns absolute dir path, no trailing slash except root) ----------
    private String normalizeDirPath(String path) {
        if (path == null || path.isEmpty()) return "/";
        if (!path.startsWith("/")) path = "/" + path;
        if (path.length() > 1 && path.endsWith("/")) path = path.substring(0, path.length() - 1);
        return path;
    }

    // ---------- Walk path and create intermediate directories if needed (if create=true) ----------
    private DirNode traverseToDir(String path, boolean create) {
        path = normalizeDirPath(path);
        if (path.equals("/")) return root;
        DirNode node = root;
        String[] parts = path.substring(1).split("/");
        StringBuilder curPath = new StringBuilder();
        for (String part : parts) {
            curPath.append("/").append(part);
            DirNode next = node.children.get(part);
            if (next == null) {
                if (!create) return null;
                next = new DirNode(part, node);
                node.children.put(part, next);
                // register in maps & sorted set
                String p = curPath.toString();
                pathToNode.put(p, next);
                dirSortedSet.add(next);
            }
            node = next;
        }
        return node;
    }

    // ---------- create directory ----------
    public boolean mkdir(String path) {
        rw.writeLock().lock();
        try {
            String normalized = normalizeDirPath(path);
            if (pathToNode.containsKey(normalized)) return false; // already exists
            traverseToDir(normalized, true);
            return true;
        } finally {
            rw.writeLock().unlock();
        }
    }

    // ---------- list directory contents ----------
    public List<String> ls(String path) {
        rw.readLock().lock();
        try {
            String normalized = normalizeDirPath(path);
            DirNode node = pathToNode.get(normalized);
            if (node == null) return Collections.emptyList();
            // combine child dirs and files, sorted lexicographically
            List<String> names = new ArrayList<>();
            names.addAll(node.children.keySet());
            names.addAll(node.files.keySet());
            Collections.sort(names);
            return names;
        } finally {
            rw.readLock().unlock();
        }
    }

    // ---------- add file (creates dirs if needed) ----------
    public boolean addFile(String dirPath, String fileName, long size) {
        if (fileName == null || fileName.isEmpty() || size < 0) return false;
        rw.writeLock().lock();
        try {
            DirNode dir = traverseToDir(dirPath, true);
            FileEntry existing = dir.files.get(fileName);
            long delta = size;
            if (existing != null) {
                delta = size - existing.size; // difference if overwrite
            }
            dir.files.put(fileName, new FileEntry(fileName, size));
            if (delta != 0) updateSizeOnAncestors(dir, delta);
            return true;
        } finally {
            rw.writeLock().unlock();
        }
    }

    // ---------- read file ----------
    public FileEntry readFile(String dirPath, String fileName) {
        rw.readLock().lock();
        try {
            String normalized = normalizeDirPath(dirPath);
            DirNode node = pathToNode.get(normalized);
            if (node == null) return null;
            return node.files.get(fileName);
        } finally {
            rw.readLock().unlock();
        }
    }

    // ---------- delete file ----------
    public boolean deleteFile(String dirPath, String fileName) {
        rw.writeLock().lock();
        try {
            String normalized = normalizeDirPath(dirPath);
            DirNode node = pathToNode.get(normalized);
            if (node == null) return false;
            FileEntry removed = node.files.remove(fileName);
            if (removed != null) {
                updateSizeOnAncestors(node, -removed.size);
                return true;
            }
            return false;
        } finally {
            rw.writeLock().unlock();
        }
    }

    // ---------- get size of directory (O(1)) ----------
    public long getSize(String dirPath) {
        rw.readLock().lock();
        try {
            String normalized = normalizeDirPath(dirPath);
            DirNode node = pathToNode.get(normalized);
            if (node == null) return 0;
            return node.totalSize;
        } finally {
            rw.readLock().unlock();
        }
    }

    // ---------- top N directories by size ----------
    public List<String> topNDirectories(int k) {
        rw.readLock().lock();
        try {
            List<String> res = new ArrayList<>(k);
            int i = 0;
            for (DirNode dn : dirSortedSet) {
                if (i++ >= k) break;
                res.add(dn.fullPath() + " (size=" + dn.totalSize + ")");
            }
            return res;
        } finally {
            rw.readLock().unlock();
        }
    }

    // ---------- internal: update sizes and maintain sorted set ----------
    private void updateSizeOnAncestors(DirNode start, long delta) {
        DirNode cur = start;
        // We must remove/reinsert nodes in sorted set when their totalSize changes
        while (cur != null) {
            // update sorted set: remove old entry, mutate size, add back
            dirSortedSet.remove(cur);
            cur.totalSize += delta;
            dirSortedSet.add(cur);
            cur = cur.parent;
        }
    }

    // ---------- delete directory (recursive) ----------
    public boolean deleteDirectory(String path) {
        rw.writeLock().lock();
        try {
            String normalized = normalizeDirPath(path);
            if (normalized.equals("/")) return false; // don't delete root
            DirNode node = pathToNode.get(normalized);
            if (node == null) return false;
            long sizeToRemove = node.totalSize;
            // remove subtree entries from pathToNode and dirSortedSet
            Deque<DirNode> stack = new ArrayDeque<>();
            stack.push(node);
            while (!stack.isEmpty()) {
                DirNode d = stack.pop();
                pathToNode.remove(d.fullPath());
                dirSortedSet.remove(d);
                for (DirNode child : d.children.values()) stack.push(child);
            }
            // remove reference from parent
            node.parent.children.remove(node.name);
            // update ancestor sizes
            updateSizeOnAncestors(node.parent, -sizeToRemove);
            return true;
        } finally {
            rw.writeLock().unlock();
        }
    }

    // ---------- debug helper ----------
    public void dumpAllDirs() {
        rw.readLock().lock();
        try {
            System.out.println("All dirs:");
            for (String p : pathToNode.keySet()) {
                System.out.println(p + " size=" + pathToNode.get(p).totalSize);
            }
        } finally {
            rw.readLock().unlock();
        }
    }

    // ---------- Node definitions ----------
    static class FileEntry {
        final String name;
        final long size;

        FileEntry(String name, long size) {
            this.name = name;
            this.size = size;
        }
    }

    static class DirNode {
        final String name;
        final DirNode parent;
        final Map<String, DirNode> children = new HashMap<>();
        final Map<String, FileEntry> files = new HashMap<>();
        long totalSize = 0; // total size of files in this dir and all subdirs

        DirNode(String name, DirNode parent) {
            this.name = name;
            this.parent = parent;
        }

        String fullPath() {
            if (parent == null) return "/";
            // build path by climbing up (avoid heavy ops in hot path in real system)
            Deque<String> parts = new ArrayDeque<>();
            DirNode cur = this;
            while (cur != null && cur.parent != null) {
                parts.addFirst(cur.name);
                cur = cur.parent;
            }
            return "/" + String.join("/", parts);
        }
    }
}
