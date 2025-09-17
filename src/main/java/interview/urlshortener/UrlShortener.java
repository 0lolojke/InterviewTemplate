package interview.urlshortener;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

public class UrlShortener {
    private static final String BASE = "http://tinyurl.com/";
    private static final char[] ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ".toCharArray();
    private static final int KEY_LENGTH = 7;

    private final Map<String, String> shortToLong = new ConcurrentHashMap<>();
    private final Map<String, String> longToShort = new ConcurrentHashMap<>();
    private final Supplier<String> keySupplier;

    public UrlShortener() {
        this.keySupplier = this::randomKey;
    }

    // For tests
    protected UrlShortener(Supplier<String> keySupplier) {
        this.keySupplier = (keySupplier == null) ? this::randomKey : keySupplier;
    }

    public String encode(String longUrl) {
        if (longUrl == null || longUrl.isEmpty()) return null;

        String key = longToShort.computeIfAbsent(longUrl, this::reserveUniqueKey);

        return BASE + key;
    }

    public String decode(String shortUrl) {
        if (shortUrl == null) return null;
        String key = shortUrl.startsWith(BASE) ? shortUrl.substring(BASE.length()) : shortUrl;
        return shortToLong.get(key);
    }

    private String randomKey() {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        char[] buf = new char[KEY_LENGTH];
        for (int i = 0; i < KEY_LENGTH; i++) {
            buf[i] = ALPHABET[rnd.nextInt(ALPHABET.length)];
        }
        return new String(buf);
    }

    private String reserveUniqueKey(String url) {
        String k = keySupplier.get();
        while (shortToLong.putIfAbsent(k, url) != null) {
            k = keySupplier.get();
        }
        return k;
    }
}
