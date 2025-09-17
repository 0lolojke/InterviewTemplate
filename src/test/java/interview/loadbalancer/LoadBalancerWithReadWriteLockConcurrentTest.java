package interview.loadbalancer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class LoadBalancerWithReadWriteLockConcurrentTest {

    private final List<ExecutorService> executorsToShutdown = new ArrayList<>();
    private static final int MAX_CAPACITY = 10;

    @AfterEach
    void tearDown() {
        for (ExecutorService ex : executorsToShutdown) {
            ex.shutdownNow();
        }
        executorsToShutdown.clear();
    }

    private ExecutorService newExecutor(int threads) {
        ExecutorService ex = Executors.newFixedThreadPool(threads);
        executorsToShutdown.add(ex);
        return ex;
    }

    private static LoadBalancerWithReadWriteLock newLB(SelectionStrategy strategy) {
        return new LoadBalancerWithReadWriteLock(new ArrayList<>(), MAX_CAPACITY, strategy);
    }

    @Test
    void testConcurrentRegisterSameAddressIdempotentAndThreadSafe() throws Exception {
        LoadBalancerWithReadWriteLock lb = newLB(new RandomSelectionStrategy());
        String address = "srv-1";
        int threads = 32;

        ExecutorService ex = newExecutor(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(ex.submit(() -> {
                start.await(2, TimeUnit.SECONDS);
                return lb.register(address);
            }));
        }

        start.countDown();

        int success = 0;
        int falseReturns = 0;
        for (Future<Boolean> f : futures) {
            Boolean succeed = f.get(2, TimeUnit.SECONDS);
            if (succeed) {
                success++;
            } else {
                falseReturns++;
            }
        }

        assertEquals(1, success, "Only one thread must register address");
        assertEquals(threads - 1, falseReturns, "Other than one must return false");
        assertEquals(1, lb.getAllAddresses().size(), "Address pool size must have only one address");
        assertTrue(lb.getAllAddresses().contains(address));
    }

    @Test
    void testConcurrentRegisterUpToCapacityThrowsAfterLimitNoDuplicates() throws Exception {
        LoadBalancerWithReadWriteLock lb = newLB(new RandomSelectionStrategy());
        int attempts = 100;
        ExecutorService ex = newExecutor(16);
        CountDownLatch start = new CountDownLatch(1);

        AtomicInteger success = new AtomicInteger();
        AtomicInteger duplicateFalse = new AtomicInteger();
        AtomicInteger capacityErrors = new AtomicInteger();

        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < attempts; i++) {
            final String addr = "srv-" + i;
            tasks.add(() -> {
                start.await(1, TimeUnit.SECONDS);
                try {
                    boolean succeed = lb.register(addr);
                    if (succeed) success.incrementAndGet();
                    else duplicateFalse.incrementAndGet();
                } catch (IllegalStateException e) {

                    if (e.getMessage() != null && e.getMessage().contains("Capacity reached")) {
                        capacityErrors.incrementAndGet();
                    } else {
                        throw e;
                    }
                }
                return null;
            });
        }

        List<Future<Void>> futures = tasks.stream().map(ex::submit).toList();
        start.countDown();
        for (Future<Void> f : futures) f.get(3, TimeUnit.SECONDS);

        int poolSize = lb.getAllAddresses().size();
        assertEquals(MAX_CAPACITY, poolSize, "Address pool size have max capacity");
        assertEquals(MAX_CAPACITY, success.get(), "Success registration equals to MAX capacity");
        assertEquals(0, duplicateFalse.get(), "There is no duplicates");
        assertTrue(capacityErrors.get() >= attempts - MAX_CAPACITY,
                "Attempts more than MAX capacity must be throws exceptions");
    }

    @Test
    void testRoundRobinConcurrentDistributionExactFairness() throws Exception {
        List<String> seed = new ArrayList<>();
        seed.add("a");
        seed.add("b");
        seed.add("c");
        seed.add("d");

        LoadBalancerWithReadWriteLock lb = new LoadBalancerWithReadWriteLock(seed, new RoundRobinStrategy());

        int calls = 4000;
        int threads = 32;

        ExecutorService ex = newExecutor(threads);
        CountDownLatch start = new CountDownLatch(1);

        ConcurrentMap<String, AtomicInteger> counts = new ConcurrentHashMap<>();
        seed.forEach(s -> counts.put(s, new AtomicInteger()));

        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < calls; i++) {
            tasks.add(() -> {
                start.await(1, TimeUnit.SECONDS);
                String addr = lb.getAddress();
                counts.get(addr).incrementAndGet();
                return null;
            });
        }

        List<Future<Void>> futures = tasks.stream().map(ex::submit).toList();
        start.countDown();
        for (Future<Void> f : futures) f.get(3, TimeUnit.SECONDS);

        int expected = calls / seed.size();
        for (String s : seed) {
            assertEquals(expected, counts.get(s).get(), "All addresses must choose equals times");
        }
    }

    @Test
    void testRandomStrategyConcurrentReturnsOnlyFromPoolAndShowsVariety() throws Exception {
        List<String> seed = new ArrayList<>(List.of("x", "y", "z"));
        LoadBalancerWithReadWriteLock lb = new LoadBalancerWithReadWriteLock(seed, new RandomSelectionStrategy());

        int calls = 2000;
        int threads = 32;

        ExecutorService ex = newExecutor(threads);
        CountDownLatch start = new CountDownLatch(1);

        Set<String> seen = ConcurrentHashMap.newKeySet();
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < calls; i++) {
            tasks.add(() -> {
                start.await(1, TimeUnit.SECONDS);
                String addr = lb.getAddress();
                assertTrue(seed.contains(addr), "Address must be from pool");
                seen.add(addr);
                return null;
            });
        }

        List<Future<Void>> futures = tasks.stream().map(ex::submit).toList();
        start.countDown();
        for (Future<Void> f : futures) f.get(3, TimeUnit.SECONDS);

        assertTrue(seen.size() >= 3, "должны увидеть как минимум 2 разных адреса");
        assertTrue(seen.size() <= seed.size());
    }

    @Test
    void testConcurrentRegisterWhileGettingNoGetAddressExceptions() throws Exception {
        List<String> seed = new ArrayList<>(List.of("boot"));
        LoadBalancerWithReadWriteLock lb = new LoadBalancerWithReadWriteLock(seed, MAX_CAPACITY, new RandomSelectionStrategy());

        int regThreads = 8;
        int getThreads = 16;
        int regs = 200;
        int gets = 2000;

        ExecutorService ex = newExecutor(regThreads + getThreads);
        CountDownLatch start = new CountDownLatch(1);

        // Registers
        List<Callable<Void>> regTasks = new ArrayList<>();
        for (int i = 0; i < regs; i++) {
            final String addr = "srv-" + i;
            regTasks.add(() -> {
                start.await(1, TimeUnit.SECONDS);
                try {
                    lb.register(addr);
                } catch (IllegalStateException e) {
                    // допустимо переполнение capacity
                    if (e.getMessage() == null || !e.getMessage().contains("Capacity reached")) {
                        throw e;
                    }
                }
                return null;
            });
        }

        // Readers
        AtomicInteger getErrors = new AtomicInteger();
        List<Callable<Void>> getTasks = new ArrayList<>();
        for (int i = 0; i < gets; i++) {
            getTasks.add(() -> {
                start.await(1, TimeUnit.SECONDS);
                try {
                    String addr = lb.getAddress();
                    assertNotNull(addr);
                } catch (RuntimeException e) {
                    getErrors.incrementAndGet();
                }
                return null;
            });
        }

        List<Callable<Void>> all = new ArrayList<>();
        all.addAll(regTasks);
        all.addAll(getTasks);

        List<Future<Void>> futures = all.stream().map(ex::submit).toList();
        start.countDown();
        for (Future<Void> f : futures) f.get(5, TimeUnit.SECONDS);

        assertEquals(0, getErrors.get(), "getAddress must not throws exceptions while registering new addresses");
        assertFalse(lb.getAllAddresses().isEmpty(), "after test pool mustn't be empty");
    }
}
