package net.jejer.hipda.okhttp;

import androidx.annotation.NonNull;

import net.jejer.hipda.utils.HiUtils;
import net.jejer.hipda.utils.Logger;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import okhttp3.Dns;

/**
 * Thread-safe DNS cache with lightweight IPv4/IPv6 TCP-443 racing (Happy Eyeballs style)
 * for forum/CDN hosts, automatically preferring whichever IP family is fastest and reachable
 * on the current carrier/Wi-Fi network.
 */
public class CachedDns implements Dns {

    private static final long CACHE_TTL_MS = 10 * 60 * 1000L;
    private static final int PROBE_PORT = 443;
    private static final int PROBE_TIMEOUT_MS = 1200;
    private static final int WINNER_GRACE_MS = 150;
    private static final int MAX_PROBE_ADDRS = 6;

    private static class DnsCacheEntry {
        final List<InetAddress> addresses;
        final long updatedAt;

        DnsCacheEntry(List<InetAddress> addresses, long updatedAt) {
            this.addresses = addresses;
            this.updatedAt = updatedAt;
        }

        boolean isExpired(long now) {
            return now - updatedAt > CACHE_TTL_MS;
        }
    }

    private static class ProbeResult {
        final InetAddress address;
        final long rttMs;
        final boolean reachable;

        ProbeResult(InetAddress address, long rttMs, boolean reachable) {
            this.address = address;
            this.rttMs = rttMs;
            this.reachable = reachable;
        }
    }

    private static class SingletonHolder {
        static final CachedDns INSTANCE = new CachedDns();
    }

    private final ConcurrentHashMap<String, DnsCacheEntry> mCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Object> mHostLocks = new ConcurrentHashMap<>();
    private final ExecutorService mProbeExecutor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "dns-probe");
        t.setDaemon(true);
        return t;
    });

    private CachedDns() {
    }

    public static CachedDns getInstance() {
        return SingletonHolder.INSTANCE;
    }

    @NonNull
    @Override
    public List<InetAddress> lookup(@NonNull String hostname) throws UnknownHostException {
        boolean isForumHost = hostname.endsWith(HiUtils.CookieDomain);
        if (!isForumHost) {
            return Dns.SYSTEM.lookup(hostname);
        }

        long now = System.currentTimeMillis();
        DnsCacheEntry cached = mCache.get(hostname);
        if (cached != null && !cached.isExpired(now) && !cached.addresses.isEmpty()) {
            return cached.addresses;
        }

        Object lock = getHostLock(hostname);
        synchronized (lock) {
            now = System.currentTimeMillis();
            cached = mCache.get(hostname);
            if (cached != null && !cached.isExpired(now) && !cached.addresses.isEmpty()) {
                return cached.addresses;
            }

            List<InetAddress> raw = Dns.SYSTEM.lookup(hostname);
            if (raw.isEmpty()) {
                return raw;
            }

            List<InetAddress> ordered = raw.size() > 1 ? raceAddresses(hostname, raw) : new ArrayList<>(raw);
            List<InetAddress> unmodifiable = Collections.unmodifiableList(ordered);
            mCache.put(hostname, new DnsCacheEntry(unmodifiable, System.currentTimeMillis()));
            return unmodifiable;
        }
    }

    private Object getHostLock(String hostname) {
        Object lock = mHostLocks.get(hostname);
        if (lock == null) {
            Object newLock = new Object();
            Object existing = mHostLocks.putIfAbsent(hostname, newLock);
            lock = existing != null ? existing : newLock;
        }
        return lock;
    }

    private List<InetAddress> raceAddresses(String hostname, List<InetAddress> raw) {
        int probeCount = Math.min(raw.size(), MAX_PROBE_ADDRS);
        List<InetAddress> candidates = raw.subList(0, probeCount);

        final ConcurrentHashMap<InetAddress, ProbeResult> results = new ConcurrentHashMap<>();
        final CountDownLatch firstSuccessLatch = new CountDownLatch(1);
        final CountDownLatch allDoneLatch = new CountDownLatch(probeCount);
        final AtomicBoolean anySuccess = new AtomicBoolean(false);

        for (final InetAddress addr : candidates) {
            mProbeExecutor.execute(() -> {
                long start = System.currentTimeMillis();
                Socket socket = null;
                boolean ok = false;
                try {
                    socket = new Socket();
                    socket.connect(new InetSocketAddress(addr, PROBE_PORT), PROBE_TIMEOUT_MS);
                    ok = true;
                } catch (Exception ignored) {
                } finally {
                    if (socket != null) {
                        try {
                            socket.close();
                        } catch (Exception ignored) {
                        }
                    }
                    long rtt = System.currentTimeMillis() - start;
                    results.put(addr, new ProbeResult(addr, ok ? rtt : Long.MAX_VALUE, ok));
                    if (ok && anySuccess.compareAndSet(false, true)) {
                        firstSuccessLatch.countDown();
                    }
                    allDoneLatch.countDown();
                }
            });
        }

        try {
            if (firstSuccessLatch.await(PROBE_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                // Got a fast winner; give other candidates a brief grace window to finish so we can rank them.
                allDoneLatch.await(WINNER_GRACE_MS, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        List<InetAddress> ordered = new ArrayList<>(raw);
        Collections.sort(ordered, new Comparator<InetAddress>() {
            @Override
            public int compare(InetAddress a, InetAddress b) {
                ProbeResult ra = results.get(a);
                ProbeResult rb = results.get(b);
                boolean okA = ra != null && ra.reachable;
                boolean okB = rb != null && rb.reachable;
                if (okA && okB) {
                    return Long.compare(ra.rttMs, rb.rttMs);
                }
                if (okA) return -1;
                if (okB) return 1;
                // Fallback when neither succeeded yet: prefer IPv4 over unreachable/slow IPv6
                boolean v4A = a instanceof Inet4Address;
                boolean v4B = b instanceof Inet4Address;
                if (v4A != v4B) {
                    return v4A ? -1 : 1;
                }
                return 0;
            }
        });

        if (Logger.isDebug() && !ordered.isEmpty()) {
            InetAddress best = ordered.get(0);
            ProbeResult bestRes = results.get(best);
            Logger.d("DNS race for " + hostname + " winner=" + best.getHostAddress()
                    + (bestRes != null && bestRes.reachable ? (" (" + bestRes.rttMs + "ms)") : " (fallback)"));
        }
        return ordered;
    }

    public void clearCache() {
        mCache.clear();
    }

}
