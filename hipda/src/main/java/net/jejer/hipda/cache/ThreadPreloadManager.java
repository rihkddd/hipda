package net.jejer.hipda.cache;

import android.content.Context;
import android.text.TextUtils;

import com.bumptech.glide.Glide;

import net.jejer.hipda.async.LoginHelper;
import net.jejer.hipda.bean.ContentImg;
import net.jejer.hipda.bean.DetailListBean;
import net.jejer.hipda.bean.HiSettingsHelper;
import net.jejer.hipda.bean.SimpleListItemBean;
import net.jejer.hipda.bean.ThreadBean;
import net.jejer.hipda.job.GlideImageJob;
import net.jejer.hipda.okhttp.OkHttpHelper;
import net.jejer.hipda.ui.HiApplication;
import net.jejer.hipda.utils.Connectivity;
import net.jejer.hipda.utils.HiParserThreadDetail;
import net.jejer.hipda.utils.HiUtils;
import net.jejer.hipda.utils.Logger;

import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Background silent preloader for thread pages and their images.
 * Prioritizes threads most likely to be clicked next (visible viewport -> below -> above -> rest),
 * with low concurrency, tiered request pacing, and automatic error/rate-limit backoff.
 */
public class ThreadPreloadManager {

    private static final String PRELOAD_TAG = "thread_preload";
    private static final int HTML_THREAD_COUNT = 1;
    private static final int IMAGE_THREAD_COUNT = 2;
    private static final int BELOW_VIEWPORT_WINDOW = 12;
    private static final int ABOVE_VIEWPORT_WINDOW = 6;

    // Request pacing intervals (applied only before actual network fetches, skipped on cache hit)
    private static final long HTML_INTERVAL_ADJACENT_MS = 100L;
    private static final long HTML_INTERVAL_VISIBLE_MS = 250L;
    private static final long HTML_INTERVAL_NEARBY_MS = 500L;
    private static final long HTML_INTERVAL_REMAINING_MS = 800L;
    private static final long IMAGE_INTERVAL_MS = 150L;

    // Backoff parameters for auth expiry, HTTP 429/503 rate limiting, and consecutive errors
    private static final long AUTH_BACKOFF_MS = 60 * 1000L;
    private static final long RATE_LIMIT_BASE_BACKOFF_MS = 60 * 1000L;
    private static final long ERROR_BASE_BACKOFF_MS = 15 * 1000L;
    private static final long MAX_BACKOFF_MS = 5 * 60 * 1000L;
    private static final int ERROR_BACKOFF_THRESHOLD = 2;

    // Priority base tiers (lower value = higher priority)
    private static final int PRIORITY_DETAIL_ADJACENT = 0;
    private static final int PRIORITY_VISIBLE_NORMAL = 10;
    private static final int PRIORITY_VISIBLE_STICKY = 110;
    private static final int PRIORITY_BELOW_VIEWPORT = 210;
    private static final int PRIORITY_ABOVE_VIEWPORT = 310;
    private static final int PRIORITY_REMAINING = 410;

    private static class SingletonHolder {
        static final ThreadPreloadManager INSTANCE = new ThreadPreloadManager();
    }

    public static ThreadPreloadManager getInstance() {
        return SingletonHolder.INSTANCE;
    }

    private final PriorityBlockingQueue<Runnable> mHtmlQueue = new PriorityBlockingQueue<>();
    private final ThreadPoolExecutor mHtmlExecutor;

    private final PriorityBlockingQueue<Runnable> mImageQueue = new PriorityBlockingQueue<>();
    private final ThreadPoolExecutor mImageExecutor;

    private final Set<String> mQueuedHtmlKeys = Collections.newSetFromMap(new ConcurrentHashMap<String, Boolean>());
    private final ConcurrentHashMap<String, CountDownLatch> mInFlightHtml = new ConcurrentHashMap<>();
    private final Set<String> mQueuedOrActiveImages = Collections.newSetFromMap(new ConcurrentHashMap<String, Boolean>());

    private final AtomicLong mEpoch = new AtomicLong(0);
    private final AtomicLong mSequence = new AtomicLong(0);

    private final Object mPauseLock = new Object();
    private final Object mHtmlPaceLock = new Object();
    private final Object mImagePaceLock = new Object();
    private volatile boolean mPaused = false;
    private volatile long mAuthBackoffUntil = 0;
    private volatile long mErrorBackoffUntil = 0;
    private final AtomicInteger mConsecutiveErrors = new AtomicInteger(0);
    private long mLastHtmlFetchTime = 0;
    private long mLastImageFetchTime = 0;
    private volatile String mCurrentContextKey = "";

    private ThreadPreloadManager() {
        mHtmlExecutor = new ThreadPoolExecutor(
                HTML_THREAD_COUNT, HTML_THREAD_COUNT,
                30L, TimeUnit.SECONDS,
                mHtmlQueue,
                r -> {
                    Thread t = new Thread(r, "preload-html");
                    t.setPriority(Thread.MIN_PRIORITY + 1);
                    return t;
                });
        mHtmlExecutor.allowCoreThreadTimeOut(true);

        mImageExecutor = new ThreadPoolExecutor(
                IMAGE_THREAD_COUNT, IMAGE_THREAD_COUNT,
                30L, TimeUnit.SECONDS,
                mImageQueue,
                r -> {
                    Thread t = new Thread(r, "preload-img");
                    t.setPriority(Thread.MIN_PRIORITY);
                    return t;
                });
        mImageExecutor.allowCoreThreadTimeOut(true);
    }

    public void onAppBackground() {
        mPaused = true;
    }

    public void onAppForeground() {
        synchronized (mPauseLock) {
            mPaused = false;
            mPauseLock.notifyAll();
        }
    }

    public void resetAuthBackoff() {
        mAuthBackoffUntil = 0;
        mErrorBackoffUntil = 0;
        mConsecutiveErrors.set(0);
    }

    public void cancelAll() {
        mEpoch.incrementAndGet();
        mHtmlQueue.clear();
        mQueuedHtmlKeys.clear();
        mImageQueue.clear();
        mQueuedOrActiveImages.clear();
    }

    /**
     * Updates the preload queue for a ThreadListFragment with viewport-aware prioritization.
     */
    public void updateThreadList(String contextKey, List<ThreadBean> threads, int firstVisible, int lastVisible) {
        if (threads == null || threads.isEmpty() || !canPreloadNow()) {
            return;
        }

        List<PreloadCandidate> candidates = new ArrayList<>(threads.size());
        for (ThreadBean bean : threads) {
            if (bean == null || !HiUtils.isValidId(bean.getTid())) {
                continue;
            }
            int replyCount = -1;
            if (!TextUtils.isEmpty(bean.getCountCmts()) && TextUtils.isDigitsOnly(bean.getCountCmts())) {
                try {
                    replyCount = Integer.parseInt(bean.getCountCmts());
                } catch (NumberFormatException ignored) {
                }
            }
            candidates.add(new PreloadCandidate(bean.getTid(), 1, replyCount, bean.isSticky()));
        }

        scheduleCandidates(contextKey, candidates, firstVisible, lastVisible);
    }

    /**
     * Updates the preload queue for a SimpleListFragment (Favorites, New Posts, My Posts, etc.).
     */
    public void updateSimpleList(String contextKey, List<SimpleListItemBean> items, int firstVisible, int lastVisible) {
        if (items == null || items.isEmpty() || !canPreloadNow()) {
            return;
        }

        List<PreloadCandidate> candidates = new ArrayList<>(items.size());
        Set<String> seenTids = new HashSet<>();
        for (SimpleListItemBean item : items) {
            if (item == null || !HiUtils.isValidId(item.getTid())) {
                continue;
            }
            if (!seenTids.add(item.getTid())) {
                continue;
            }
            candidates.add(new PreloadCandidate(item.getTid(), 1, -1, false));
        }

        scheduleCandidates(contextKey, candidates, firstVisible, lastVisible);
    }

    /**
     * Proactively preloads adjacent pages (page + 1, then page - 1) of the currently open thread.
     */
    public void preloadAdjacentPages(String tid, int currentPage, int maxPage) {
        if (!HiUtils.isValidId(tid) || !canPreloadNow()) {
            return;
        }
        long epoch = mEpoch.get();
        if (currentPage > 0 && currentPage < maxPage) {
            enqueueHtmlTask(tid, currentPage + 1, -1, PRIORITY_DETAIL_ADJACENT, epoch, true);
        }
        if (currentPage > 1) {
            enqueueHtmlTask(tid, currentPage - 1, -1, PRIORITY_DETAIL_ADJACENT + 1, epoch, true);
        }
    }

    /**
     * Enqueues all images in a DetailListBean for silent background preloading.
     */
    public void preloadImagesForPage(DetailListBean detailListBean, int basePriority) {
        if (detailListBean == null || !canPreloadNow()) {
            return;
        }
        ArrayList<ContentImg> images = detailListBean.getContentImages();
        if (images == null || images.isEmpty()) {
            return;
        }
        String policy = HiSettingsHelper.getInstance().getCurrectImagePolicy();
        long epoch = mEpoch.get();
        int idx = 0;
        for (ContentImg img : images) {
            if (img == null) {
                continue;
            }
            String thumbUrl = img.getThumbUrl();
            String fullUrl = img.getContent();
            boolean isThumb = !(HiSettingsHelper.IMAGE_POLICY_ORIGINAL.equals(policy)
                    || TextUtils.isEmpty(thumbUrl)
                    || fullUrl.equals(thumbUrl)
                    || ImageContainer.getImageInfo(fullUrl).isSuccess());
            String targetUrl = isThumb ? thumbUrl : fullUrl;
            if (TextUtils.isEmpty(targetUrl)) {
                continue;
            }
            if (ImageContainer.getImageInfo(targetUrl).isSuccess()) {
                continue;
            }
            int imgPriority = basePriority * 100 + Math.min(idx, 99);
            if (mQueuedOrActiveImages.add(targetUrl)) {
                mImageExecutor.execute(new ImagePreloadTask(targetUrl, imgPriority, epoch, mSequence.incrementAndGet()));
            }
            idx++;
        }
    }

    /**
     * If a background preload for (tid, page) is currently in-flight, waits briefly for it to finish
     * so the foreground request can read directly from cache instead of duplicating network work.
     */
    public boolean awaitInFlight(String tid, int page, long timeoutMs) {
        if (TextUtils.isEmpty(tid) || page <= 0) {
            return false;
        }
        CountDownLatch latch = mInFlightHtml.get(ThreadPreloadCache.makeKey(tid, page));
        if (latch == null) {
            return false;
        }
        try {
            return latch.await(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void scheduleCandidates(String contextKey, List<PreloadCandidate> candidates, int firstVisible, int lastVisible) {
        int size = candidates.size();
        if (size == 0) {
            return;
        }

        if (firstVisible < 0) firstVisible = 0;
        if (lastVisible < firstVisible) lastVisible = Math.min(firstVisible + 10, size - 1);
        if (firstVisible >= size) firstVisible = 0;
        if (lastVisible >= size) lastVisible = size - 1;

        boolean contextChanged = !TextUtils.equals(mCurrentContextKey, contextKey);
        mCurrentContextKey = contextKey;

        long newEpoch = mEpoch.incrementAndGet();

        // Clear queued (not yet started) list tasks so newly prioritized viewport items run immediately.
        mHtmlQueue.clear();
        mQueuedHtmlKeys.clear();
        if (contextChanged) {
            mImageQueue.clear();
            mQueuedOrActiveImages.clear();
        }

        int normalVisibleRank = 0;
        int stickyVisibleRank = 0;
        int belowRank = 0;
        int aboveRank = 0;
        int remainingRank = 0;

        // 1. Visible viewport items (non-sticky first, then sticky)
        for (int i = firstVisible; i <= lastVisible; i++) {
            PreloadCandidate c = candidates.get(i);
            int priority = c.sticky
                    ? PRIORITY_VISIBLE_STICKY + (stickyVisibleRank++)
                    : PRIORITY_VISIBLE_NORMAL + (normalVisibleRank++);
            enqueueHtmlTask(c.tid, c.page, c.replyCount, priority, newEpoch, false);
        }

        // 2. Immediately below viewport (most likely next scroll target)
        int belowEnd = Math.min(size - 1, lastVisible + BELOW_VIEWPORT_WINDOW);
        for (int i = lastVisible + 1; i <= belowEnd; i++) {
            PreloadCandidate c = candidates.get(i);
            enqueueHtmlTask(c.tid, c.page, c.replyCount, PRIORITY_BELOW_VIEWPORT + (belowRank++), newEpoch, false);
        }

        // 3. Immediately above viewport (reverse order, closest to viewport first)
        int aboveStart = Math.max(0, firstVisible - ABOVE_VIEWPORT_WINDOW);
        for (int i = firstVisible - 1; i >= aboveStart; i--) {
            PreloadCandidate c = candidates.get(i);
            enqueueHtmlTask(c.tid, c.page, c.replyCount, PRIORITY_ABOVE_VIEWPORT + (aboveRank++), newEpoch, false);
        }

        // 4. Remaining items below
        for (int i = belowEnd + 1; i < size; i++) {
            PreloadCandidate c = candidates.get(i);
            enqueueHtmlTask(c.tid, c.page, c.replyCount, PRIORITY_REMAINING + (remainingRank++), newEpoch, false);
        }

        // 5. Remaining items above
        for (int i = aboveStart - 1; i >= 0; i--) {
            PreloadCandidate c = candidates.get(i);
            enqueueHtmlTask(c.tid, c.page, c.replyCount, PRIORITY_REMAINING + (remainingRank++), newEpoch, false);
        }
    }

    private void enqueueHtmlTask(String tid, int page, int replyCount, int priority, long epoch, boolean pinned) {
        String key = ThreadPreloadCache.makeKey(tid, page);
        if (mInFlightHtml.containsKey(key)) {
            return;
        }
        if (mQueuedHtmlKeys.add(key)) {
            mHtmlExecutor.execute(new HtmlPreloadTask(tid, page, replyCount, priority, epoch, mSequence.incrementAndGet(), pinned));
        }
    }

    private boolean canPreloadNow() {
        long now = System.currentTimeMillis();
        if (now < mAuthBackoffUntil || now < mErrorBackoffUntil) {
            return false;
        }
        Context ctx = HiApplication.getAppContext();
        if (ctx == null) {
            return false;
        }
        if (!LoginHelper.isLoggedIn()) {
            return false;
        }
        return Connectivity.isConnected(ctx);
    }

    private long getHtmlIntervalForPriority(int priority) {
        if (priority < PRIORITY_VISIBLE_NORMAL) {
            return HTML_INTERVAL_ADJACENT_MS;
        } else if (priority < PRIORITY_BELOW_VIEWPORT) {
            return HTML_INTERVAL_VISIBLE_MS;
        } else if (priority < PRIORITY_REMAINING) {
            return HTML_INTERVAL_NEARBY_MS;
        }
        return HTML_INTERVAL_REMAINING_MS;
    }

    private void paceHtmlRequest(int priority) throws InterruptedException {
        long interval = getHtmlIntervalForPriority(priority);
        synchronized (mHtmlPaceLock) {
            long now = System.currentTimeMillis();
            long waitMs = (mLastHtmlFetchTime + interval) - now;
            if (waitMs > 0) {
                Thread.sleep(waitMs);
            }
            mLastHtmlFetchTime = System.currentTimeMillis();
        }
    }

    private void paceImageRequest() throws InterruptedException {
        synchronized (mImagePaceLock) {
            long now = System.currentTimeMillis();
            long waitMs = (mLastImageFetchTime + IMAGE_INTERVAL_MS) - now;
            if (waitMs > 0) {
                Thread.sleep(waitMs);
            }
            mLastImageFetchTime = System.currentTimeMillis();
        }
    }

    private void recordNetworkSuccess() {
        mConsecutiveErrors.set(0);
        mErrorBackoffUntil = 0;
    }

    private void recordNetworkFailure(Exception e) {
        String msg = e != null ? e.getMessage() : null;
        boolean rateLimited = msg != null && (
                msg.contains(OkHttpHelper.ERROR_CODE_PREFIX + "429")
                        || msg.contains(OkHttpHelper.ERROR_CODE_PREFIX + "503")
                        || msg.contains("429")
                        || msg.contains("503"));
        int errors = mConsecutiveErrors.incrementAndGet();
        long backoffMs = 0;
        if (rateLimited) {
            int shift = Math.min(errors - 1, 3);
            backoffMs = Math.min(RATE_LIMIT_BASE_BACKOFF_MS << shift, MAX_BACKOFF_MS);
        } else if (errors >= ERROR_BACKOFF_THRESHOLD) {
            int shift = Math.min(errors - ERROR_BACKOFF_THRESHOLD, 4);
            backoffMs = Math.min(ERROR_BASE_BACKOFF_MS << shift, MAX_BACKOFF_MS);
        }
        if (backoffMs > 0) {
            mErrorBackoffUntil = System.currentTimeMillis() + backoffMs;
            Logger.d("Preload backoff triggered for " + (backoffMs / 1000) + "s (rateLimited=" + rateLimited + ", errors=" + errors + ")");
        }
    }

    private void waitIfPaused() throws InterruptedException {
        synchronized (mPauseLock) {
            while (mPaused) {
                mPauseLock.wait();
            }
        }
    }

    private static class PreloadCandidate {
        final String tid;
        final int page;
        final int replyCount;
        final boolean sticky;

        PreloadCandidate(String tid, int page, int replyCount, boolean sticky) {
            this.tid = tid;
            this.page = page;
            this.replyCount = replyCount;
            this.sticky = sticky;
        }
    }

    private class HtmlPreloadTask implements Runnable, Comparable<Runnable> {
        final String tid;
        final int page;
        final int replyCount;
        final int priority;
        final long epoch;
        final long seq;
        final boolean pinned;

        HtmlPreloadTask(String tid, int page, int replyCount, int priority, long epoch, long seq, boolean pinned) {
            this.tid = tid;
            this.page = page;
            this.replyCount = replyCount;
            this.priority = priority;
            this.epoch = epoch;
            this.seq = seq;
            this.pinned = pinned;
        }

        @Override
        public int compareTo(Runnable other) {
            if (other instanceof HtmlPreloadTask) {
                HtmlPreloadTask o = (HtmlPreloadTask) other;
                int cmp = Integer.compare(this.priority, o.priority);
                if (cmp != 0) return cmp;
                return Long.compare(this.seq, o.seq);
            }
            return 0;
        }

        @Override
        public void run() {
            String key = ThreadPreloadCache.makeKey(tid, page);
            mQueuedHtmlKeys.remove(key);

            try {
                waitIfPaused();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }

            if (!pinned && epoch < mEpoch.get()) {
                return;
            }
            if (!canPreloadNow()) {
                return;
            }

            ThreadPreloadCache cache = ThreadPreloadCache.getInstance();
            if (cache.hasFreshEntry(tid, page, replyCount)) {
                // Already fresh in cache; still warm up L1 & images if this is a high-priority visible item.
                if (priority < PRIORITY_BELOW_VIEWPORT) {
                    ThreadPreloadCache.CacheEntry entry = cache.get(tid, page);
                    if (entry != null) {
                        preloadImagesForPage(entry.data, priority);
                    }
                }
                return;
            }

            CountDownLatch latch = new CountDownLatch(1);
            if (mInFlightHtml.putIfAbsent(key, latch) != null) {
                return;
            }

            try {
                paceHtmlRequest(priority);
                waitIfPaused();
                if ((!pinned && epoch < mEpoch.get()) || !canPreloadNow()) {
                    return;
                }
                String url = HiUtils.DetailListUrl + tid + "&page=" + page;
                String resp = OkHttpHelper.getInstance().get(url, PRELOAD_TAG, OkHttpHelper.FORCE_NETWORK);
                if (TextUtils.isEmpty(resp)) {
                    return;
                }
                Document doc = Jsoup.parse(resp);
                if (!LoginHelper.checkLoggedin(doc)) {
                    mAuthBackoffUntil = System.currentTimeMillis() + AUTH_BACKOFF_MS;
                    return;
                }
                recordNetworkSuccess();
                DetailListBean data = HiParserThreadDetail.parse(HiApplication.getAppContext(), doc, tid, false);
                if (data != null && data.getCount() > 0) {
                    cache.put(tid, data.getPage(), resp, data, replyCount);
                    preloadImagesForPage(data, priority);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                recordNetworkFailure(e);
                Logger.d("Preload failed for tid=" + tid + " page=" + page + ": " + e.getMessage());
            } finally {
                mInFlightHtml.remove(key);
                latch.countDown();
            }
        }
    }

    private class ImagePreloadTask implements Runnable, Comparable<Runnable> {
        final String url;
        final int priority;
        final long epoch;
        final long seq;

        ImagePreloadTask(String url, int priority, long epoch, long seq) {
            this.url = url;
            this.priority = priority;
            this.epoch = epoch;
            this.seq = seq;
        }

        @Override
        public int compareTo(Runnable other) {
            if (other instanceof ImagePreloadTask) {
                ImagePreloadTask o = (ImagePreloadTask) other;
                int cmp = Integer.compare(this.priority, o.priority);
                if (cmp != 0) return cmp;
                return Long.compare(this.seq, o.seq);
            }
            return 0;
        }

        @Override
        public void run() {
            try {
                waitIfPaused();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                mQueuedOrActiveImages.remove(url);
                return;
            }

            try {
                ImageInfo imageInfo = ImageContainer.getImageInfo(url);
                if (imageInfo.isSuccess()) {
                    return;
                }
                // First check Glide disk cache without touching the network or pacing delay
                File cachedFile = null;
                try {
                    cachedFile = Glide.with(HiApplication.getAppContext())
                            .download(url)
                            .onlyRetrieveFromCache(true)
                            .submit()
                            .get();
                } catch (Exception ignored) {
                }
                if (cachedFile != null && cachedFile.exists()) {
                    GlideImageJob.processImageFile(url, imageInfo, cachedFile);
                    return;
                }

                if (!canPreloadNow()) {
                    return;
                }
                paceImageRequest();
                waitIfPaused();
                if (!canPreloadNow()) {
                    return;
                }
                File file = Glide.with(HiApplication.getAppContext())
                        .download(url)
                        .submit()
                        .get();
                if (file != null && file.exists()) {
                    GlideImageJob.processImageFile(url, imageInfo, file);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                // Fail silently; foreground ThreadImageLayout will still fetch on demand.
            } finally {
                mQueuedOrActiveImages.remove(url);
            }
        }
    }
}
