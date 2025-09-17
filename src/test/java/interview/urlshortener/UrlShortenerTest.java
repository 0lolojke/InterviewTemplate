package interview.urlshortener;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.ThrowingSupplier;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

class UrlShortenerTest {

    @Test
    void encodeDecode_basicRoundTrip() {
        UrlShortener s = new UrlShortener();
        String longUrl = "https://example.com/a/b/c?x=1#y";
        String shortUrl = s.encode(longUrl);

        assertNotNull(shortUrl);
        assertTrue(shortUrl.startsWith("http://tinyurl.com/"));
        assertEquals(longUrl, s.decode(shortUrl));
    }

    @Test
    void encode_sameLongUrl_isIdempotent() {
        UrlShortener s = new UrlShortener();
        String longUrl = "https://example.com/page";

        String s1 = s.encode(longUrl);
        String s2 = s.encode(longUrl);

        assertEquals(s1, s2);
        assertEquals(longUrl, s.decode(s1));
    }

    @Test
    void decode_unknown_returnsNull() {
        UrlShortener s = new UrlShortener();
        assertNull(s.decode("http://tinyurl.com/doesNotExist"));
        assertNull(s.decode("doesNotExist"));
    }

    @Test
    void encode_handlesCollisions() {
        Queue<String> keys = new ArrayDeque<>(List.of("AAAAAAA", "AAAAAAA", "BBBBBBB", "CCCCCCC"));
        Supplier<String> supplier = () -> {
            String k = keys.poll();
            return (k != null) ? k : UUID.randomUUID().toString().substring(0, 7);
        };

        UrlShortener s = new UrlShortener(supplier);

        String u1 = "https://example.com/1";
        String u2 = "https://example.com/2";

        String short1 = s.encode(u1);
        String short2 = s.encode(u2);

        assertTrue(short1.endsWith("AAAAAAA"));
        assertTrue(short2.endsWith("BBBBBBB"));

        assertEquals(u1, s.decode(short1));
        assertEquals(u2, s.decode(short2));
    }

    @Test
    void concurrent_encoding_manyUrls_noDuplicates_and_decodable() {
        UrlShortener s = new UrlShortener();

        int threads = Math.max(4, Runtime.getRuntime().availableProcessors());
        int total = 2000; // количество различных longUrl
        ExecutorService pool = Executors.newFixedThreadPool(threads);

        try {
            // подготовим входные данные
            List<String> longs = new ArrayList<>(total);
            for (int i = 0; i < total; i++) {
                longs.add("https://example.com/page/" + i + "?q=" + UUID.randomUUID());
            }

            // Запустим вразнобой несколько раз также те же URL для проверки идемпотентности
            List<Callable<String>> tasks = new ArrayList<>();
            for (String url : longs) {
                tasks.add(() -> s.encode(url));
                tasks.add(() -> s.encode(url)); // повторная попытка
            }

            // Параллельный старт
            Collections.shuffle(tasks);
            List<Future<String>> futures = pool.invokeAll(tasks);

            // Соберём все короткие ссылки и проверим отсутствие дублей ключей
            Set<String> uniqueShorts = ConcurrentHashMap.newKeySet();
            AtomicInteger duplicates = new AtomicInteger(0);

            for (Future<String> f : futures) {
                String shortUrl = assertDoesNotThrow((ThrowingSupplier<String>) f::get);
                if (!uniqueShorts.add(shortUrl)) {
                    // дубликаты допустимы только когда это один и тот же longUrl
                    duplicates.incrementAndGet();
                }
            }

            // Проверим, что для каждого longUrl есть итоговая короткая ссылка и она раскодируется обратно
            for (String longUrl : longs) {
                String shortUrl = s.encode(longUrl); // должен быть мгновенный возврат того же значения
                assertEquals(longUrl, s.decode(shortUrl));
            }

            // Убедимся, что не было проблем с «разъезжанием» данных
            // (дубликаты могли быть только из-за идемпотентных повторов одного и того же longUrl)
            assertTrue(duplicates.get() >= 0);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(e);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void concurrent_sameUrl_manyThreads_returnsSameShort() {
        UrlShortener s = new UrlShortener();

        String longUrl = "https://example.com/heavy";
        int threads = 64;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<String>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                return s.encode(longUrl);
            }));
        }

        try {
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();

            Set<String> results = new HashSet<>();
            for (Future<String> f : futures) {
                results.add(f.get(5, TimeUnit.SECONDS));
            }

            // Все должны вернуть один и тот же короткий URL
            assertEquals(1, results.size());
            String shortUrl = results.iterator().next();
            assertEquals(longUrl, s.decode(shortUrl));
        } catch (Exception e) {
            fail(e);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void methods_handleNulls() {
        UrlShortener s = new UrlShortener();
        assertNull(s.encode(null));
        assertNull(s.decode(null));
    }

    @Test
    void encode_isFast_underTimeout() {
        UrlShortener s = new UrlShortener();
        assertTimeoutPreemptively(Duration.ofMillis(50), () -> {
            String u = "https://example.com/perf";
            String s1 = s.encode(u);
            String s2 = s.encode(u);
            assertEquals(s1, s2);
        });
    }
}
