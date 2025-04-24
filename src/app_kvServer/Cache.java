package app_kvServer;

import java.util.*;
import java.util.function.ToIntFunction;

/**
 * Container used as cache, LRU/FIFO implemented by LinkedHashMap, LFU implemented by PriorityQueue
 */
public class Cache {
    private Map<String, String> cache;
    private LFUCache<String, String> lfuCache;

    public Cache(final int cacheSize, final String strategy) {
        if (strategy.equals("LFU")) {
            lfuCache = new LFUCache<String, String>(10);
        }
        else if(strategy.equals("LRU")) {
            cache = new LinkedHashMap<String, String>(cacheSize, 0.75f, true){
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
                    return size() > cacheSize;
                }
            };
        }
        else {
            cache = new LinkedHashMap<String, String>(cacheSize, 0.75f, false){
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
                    return size() > cacheSize;
                }
            };
        }
    }
    public String get(String key) {
        String result;
        if(cache == null) {
            result = lfuCache.get(key);
        }
        else {
            result = cache.get(key);
        }
        return result;
    }
    public void put(String key, String value) {
        if(cache == null) {
            if(value.equals("null")) {
                lfuCache.remove(key);
            }
            else {
                lfuCache.put(key, value);
            }
        }
        else {
            if(value.equals("null")) {
                cache.remove(key);
            }
            else {
                cache.put(key, value);
            }
        }
    }
    public void clearAll(){
        if(cache == null) {
            lfuCache.clear();
        }
        else {
            cache.clear();
        }
    }
}

/**
 * LFUCache, included frequency count to achieve LFU
 * @param <K> Key
 * @param <V> Value
 */
class LFUCache<K, V>{
    private final int capacity;
    private int size;
    private final Map<K, Node> cache;
    private final PriorityQueue<Node> frequencyQueue;

    public LFUCache(int capacity) {
        this.capacity = capacity;
        this.size = 0;
        this.cache = new HashMap<K, Node>();
        this.frequencyQueue = new PriorityQueue<Node>(new Comparator<Node>() {
            @Override
            public int compare(Node n1, Node n2) {
                return n1.frequency - n2.frequency;
            }
        });
    }

    public V get(K key) {
        if (!cache.containsKey(key)) {
            return null;
        }
        Node node = cache.get(key);
        frequencyQueue.remove(node);
        node.frequency++;
        frequencyQueue.add(node);
        return node.value;
    }

    public void put(K key, V value) {
        if (capacity == 0) {
            return;
        }

        if (cache.containsKey(key)) {
            Node node = cache.get(key);
            frequencyQueue.remove(node);
            node.value = value;
            node.frequency++;
            frequencyQueue.add(node);
        } else {
            if (size == capacity) {
                Node leastFrequent = frequencyQueue.poll();
                cache.remove(leastFrequent.key);
                size--;
            }
            Node newNode = new Node(key, value, 1);
            cache.put(key, newNode);
            frequencyQueue.add(newNode);
            size++;
        }
    }

    public void remove(K key) {
        if (cache.containsKey(key)) {
            Node node = cache.get(key);
            frequencyQueue.remove(node);
            cache.remove(key);
            size--;
        }
    }

    public void clear() {
        frequencyQueue.clear();
        cache.clear();
    }

    private class Node {
        private final K key;
        private V value;
        private int frequency;

        public Node(K key, V value, int frequency) {
            this.key = key;
            this.value = value;
            this.frequency = frequency;
        }
    }
}
