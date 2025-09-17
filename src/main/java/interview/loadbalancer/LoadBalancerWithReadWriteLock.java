package interview.loadbalancer;

import java.util.*;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class LoadBalancerWithReadWriteLock {

    private final int capacity;
    private final List<String> addresses = new ArrayList<>();
    private final SelectionStrategy selectionStrategy;
    private final ReadWriteLock rwLock = new ReentrantReadWriteLock();

    public LoadBalancerWithReadWriteLock(Collection<String> initialAddresses,
                        int capacity,
                        SelectionStrategy selectionStrategy) {
        if (capacity <= 0) throw new IllegalArgumentException("Capacity must be > 0");
        this.capacity = capacity;
        this.selectionStrategy = Objects.requireNonNull(selectionStrategy, "selectionStrategy");

        if (initialAddresses != null && !initialAddresses.isEmpty()) {
            LinkedHashSet<String> unique = new LinkedHashSet<>(initialAddresses);
            if (unique.size() > capacity) {
                throw new IllegalArgumentException("Initial addresses exceed capacity " + capacity);
            }
            for (String addr : unique) {
                validateAddress(addr);
            }
            addresses.addAll(unique);
        }
    }

    public LoadBalancerWithReadWriteLock(Collection<String> initialAddresses, SelectionStrategy selectionStrategy) {
        this(initialAddresses, 10, selectionStrategy);
    }

    public boolean register(String address) {
        validateAddress(address);
        rwLock.writeLock().lock();
        try {
            if (addresses.size() >= capacity) {
                throw new IllegalStateException("Capacity reached: " + capacity);
            }
            if (addresses.contains(address)) {
                return false;
            }
            return addresses.add(address);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public boolean deregister(String address) {
        rwLock.writeLock().lock();
        try {
            return addresses.remove(address);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public String getAddress() {
        rwLock.readLock().lock();
        try {
            if (addresses.isEmpty()) {
                throw new IllegalStateException("No addresses registered");
            }
            int idx = selectionStrategy.select(addresses.size());
            return addresses.get(idx);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    protected List<String> getAllAddresses() {
        rwLock.readLock().lock();
        try {
            return List.copyOf(addresses);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    private static void validateAddress(String address) {
        if (address == null || address.isBlank()) {
            throw new IllegalArgumentException("Address must be non-blank");
        }
    }
}
