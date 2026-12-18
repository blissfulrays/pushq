package io.pushq;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** In-memory {@link FallbackStore} for tests, with failure injection. */
class MemoryStore implements FallbackStore {

    final Map<String, byte[]> records = new ConcurrentHashMap<>();
    final Map<String, FallbackLock> locks = new ConcurrentHashMap<>();
    volatile IOException failPut;
    volatile boolean ghostKey;

    @Override
    public void put(String key, byte[] data) throws IOException {
        if (failPut != null) {
            throw failPut;
        }
        records.put(key, data.clone());
    }

    @Override
    public byte[] get(String key) {
        byte[] d = records.get(key);
        return d == null ? null : d.clone();
    }

    @Override
    public List<String> list() {
        List<String> keys = new ArrayList<>(records.keySet());
        if (ghostKey) {
            keys.add("ghost");
        }
        Collections.sort(keys);
        return keys;
    }

    @Override
    public void delete(String key) {
        records.remove(key);
        locks.remove(key);
    }

    @Override
    public synchronized boolean tryClaim(String key, String owner, Duration lease) {
        FallbackLock held = locks.get(key);
        if (held != null && !held.isExpired()) {
            return false;
        }
        locks.put(key, FallbackLock.create(owner, lease));
        return true;
    }

    @Override
    public synchronized void release(String key, String owner) {
        FallbackLock held = locks.get(key);
        if (held != null && held.getOwner().equals(owner)) {
            locks.remove(key);
        }
    }
}
