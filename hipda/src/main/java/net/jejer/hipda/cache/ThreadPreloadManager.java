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
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lightweight background preloader for thread pages and images.
 * Uses 1 HTML thread + 2 image threads with viewport priority, simple pacing, and error/rate-limit backoff.
 */
public class ThreadPreloadManager {

    private static final String PRELOAD_TAG = "thread_preload";

    // 3 simple priority tiers (lower = higher priority)
    private static final int PRIORITY_ADJACENT = 0;
    private static final int PRIORITY_VISIBLE = 100;
    private static final int PRIORITY_BACKGROUND = 300;

    // Pacing & backoff
    private static final long COLD_START_DELAY_MS = 1500L;
    private static final long HTML_FAST_INTERVAL_MS = 200L;
    private static final long HTML_SLOW_INTERVAL_MS = 600L;
    private static final long IMAGE_INTERVAL_MS = 150L;
    private static final long RATE_LIMIT_BACKOFF_MS = 60 * 1000L;
    private static final long ERROR_BACKOFF_MS = 30 * 1000L;
    private static final long MAX_BACKOFF_MS = 5 * 60 * 1000L;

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
    private final Set<String> mQueuedImages = Collections.newSetFromMap(new ConcurrentHashMap<String, Boolean>());

    private final AtomicLong mSequence = new AtomicLong(0);
    private final AtomicInteger mConsecutiveErrors = new AtomicInteger(0);
    private final long mInitTimeMs = System.currentTimeMillis();

    private final Object mPauseLock = new Object();
    private final Object mImagePaceLock = new Object();
    private volatile boolean mPaused = false;
    private volatile long mBackoffUntil = 0;
    private long mLastHtmlFetchMs = 0;
    private long mLastImageFetchMs = 0;
    private volatile String mCurrentContextKey = "";

    private ThreadPreloadManager() {
        mHtmlExecutor = new ThreadPoolExecutor(1, 1, 30L, TimeUnit.SECONDS, mHtmlQueue, r -> {
            Thread t = new Thread(r, "preload-html");
            t.setPriority(Thread.MIN_PRIORITY + 1);
            return t;
        });
        mHtmlExecutor.allowCoreThreadTimeOut(true);

        mImageExecutor = new ThreadPoolExecutor(2, 2, 30L, TimeUnit.SECONDS, mImageQueue, r -> {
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
        mBackoffUntil = 0;
        mConsecutiveErrors.set(0);
    }

    public void cancelAll() {
        mHtmlQueue.clear();
        mQueuedHtmlKeys.clear();
        mImageQueue.clear();
        mQueuedImages.clear();
    }

    public void updateThreadList(String contextKey, List<ThreadBean> threads, int firstVisible, int lastVisible) {
        if (threads == null || threads.isEmpty() || !canPreloadNow()) {
            return;
        }
        List<Candidate> list = new ArrayList<>(threads.size());
        for (ThreadBean b : threads) {
            if (b == null || !HiUtils.isValidId(b.getTid())) continue;
            int replies = -1;
            if (!TextUtils.isEmpty(b.getCountCmts()) && TextUtils.isDigitsOnly(b.getCountCmts())) {
                try {
                    replies = Integer.parseInt(b.getCountCmts());
                } catch (NumberFormatException ignored) {
                }
            }
            list.add(new Candidate(b.getTid(), replies, b.isSticky()));
        }
        scheduleList(contextKey, list, firstVisible, lastVisible);
    }

    public void updateSimpleList(String contextKey, List<SimpleListItemBean> items, int firstVisible, int lastVisible) {
        if (items == null || items.isEmpty() || !canPreloadNow()) {
            return;
        }
        List<Candidate> list = new ArrayList<>(items.size());
        Set<String> seen = new HashSet<>();
        for (SimpleListItemBean item : items) {
            if (item == null || !HiUtils.isValidId(item.getTid()) || !seen.add(item.getTid())) continue;
            list.add(new Candidate(item.getTid(), -1, false));
        }
        scheduleList(contextKey, list, firstVisible, lastVisible);
    }

    public void preloadAdjacentPages(String tid, int currentPage, int maxPage) {
        if (!HiUtils.isValidId(tid) || !canPreloadNow()) {
            return;
        }
        if (currentPage > 0 && currentPage < maxPage) {
            enqueueHtml(tid, currentPage + 1, -1, PRIORITY_ADJACENT);
        }
        if (currentPage > 1) {
            enqueueHtml(tid, currentPage - 1, -1, PRIORITY_ADJACENT + 1);
        }
    }

    public void preloadImagesForPage(DetailListBean data, int basePriority) {
        if (data == null || !canPreloadNow()) {
            return;
        }
        ArrayList<ContentImg> images = data.getContentImages();
        if (images == null || images.isEmpty()) {
            return;
        }
        String policy = HiSettingsHelper.getInstance().getCurrectImagePolicy();
        int idx = 0;
        for (ContentImg img : images) {
            if (img == null) continue;
            String thumbUrl = img.getThumbUrl();
            String fullUrl = img.getContent();
            boolean isThumb = !(HiSettingsHelper.IMAGE_POLICY_ORIGINAL.equals(policy)
                    || TextUtils.isEmpty(thumbUrl)
                    || fullUrl.equals(thumbUrl)
                    || ImageContainer.getImageInfo(fullUrl).isSuccess());
            String url = isThumb ? thumbUrl : fullUrl;
            if (TextUtils.isEmpty(url) || ImageContainer.getImageInfo(url).isSuccess()) continue;

            if (mQueuedImages.add(url)) {
                mImageExecutor.execute(new ImageTask(url, basePriority * 100 + Math.min(idx, 99), mSequence.incrementAndGet()));
            }
            idx++;
        }
    }

    private void scheduleList(String contextKey, List<Candidate> list, int firstVisible, int lastVisible) {
        int size = list.size();
        if (size == 0) return;

        firstVisible = Math.max(0, Math.min(firstVisible, size - 1));
        lastVisible = Math.max(firstVisible, Math.min(lastVisible < firstVisible ? firstVisible + 10 : lastVisible, size - 1));

        boolean contextChanged = !TextUtils.equals(mCurrentContextKey, contextKey);
        mCurrentContextKey = contextKey;

        mHtmlQueue.clear();
        mQueuedHtmlKeys.clear();
        if (contextChanged) {
            mImageQueue.clear();
            mQueuedImages.clear();
        }

        int visibleRank = 0;
        int stickyRank = 100;
        for (int i = firstVisible; i <= lastVisible; i++) {
            Candidate c = list.get(i);
            int p = PRIORITY_VISIBLE + (c.sticky ? (stickyRank++) : (visibleRank++));
            enqueueHtml(c.tid, 1, c.replyCount, p);
        }

        int bgRank = 0;
        for (int i = lastVisible + 1; i < size; i++) {
            Candidate c = list.get(i);
            enqueueHtml(c.tid, 1, c.replyCount, PRIORITY_BACKGROUND + (bgRank++));
        }
        for (int i = firstVisible - 1; i >= 0; i--) {
            Candidate c = list.get(i);
            enqueueHtml(c.tid, 1, c.replyCount, PRIORITY_BACKGROUND + (bgRank++));
        }
    }

    private void enqueueHtml(String tid, int page, int replyCount, int priority) {
        String key = ThreadPreloadCache.makeThreadKey(tid, page);
        if (mQueuedHtmlKeys.add(key)) {
            mHtmlExecutor.execute(new HtmlTask(tid, page, replyCount, priority, mSequence.incrementAndGet()));
        }
    }

    private boolean canPreloadNow() {
        if (System.currentTimeMillis() < mBackoffUntil) return false;
        Context ctx = HiApplication.getAppContext();
        return ctx != null && LoginHelper.isLoggedIn() && Connectivity.isConnected(ctx);
    }

    private void waitIfPaused() throws InterruptedException {
        synchronized (mPauseLock) {
            while (mPaused) {
                mPauseLock.wait();
            }
        }
    }

    private void waitForColdStart() throws InterruptedException {
        long remaining = (mInitTimeMs + COLD_START_DELAY_MS) - System.currentTimeMillis();
        if (remaining > 0) Thread.sleep(remaining);
    }

    private void recordFailure(Exception e) {
        String msg = e != null ? e.getMessage() : null;
        boolean rateLimited = msg != null && (msg.contains("429") || msg.contains("503"));
        int errors = mConsecutiveErrors.incrementAndGet();
        long backoff = 0;
        if (rateLimited) {
            backoff = Math.min(RATE_LIMIT_BACKOFF_MS << Math.min(errors - 1, 3), MAX_BACKOFF_MS);
        } else if (errors >= 2) {
            backoff = Math.min(ERROR_BACKOFF_MS << Math.min(errors - 2, 3), MAX_BACKOFF_MS);
        }
        if (backoff > 0) {
            mBackoffUntil = System.currentTimeMillis() + backoff;
        }
    }

    private static class Candidate {
        final String tid;
        final int replyCount;
        final boolean sticky;

        Candidate(String tid, int replyCount, boolean sticky) {
            this.tid = tid;
            this.replyCount = replyCount;
            this.sticky = sticky;
        }
    }

    private abstract static class PriorityTask implements Runnable, Comparable<Runnable> {
        final int priority;
        final long seq;

        PriorityTask(int priority, long seq) {
            this.priority = priority;
            this.seq = seq;
        }

        @Override
        public int compareTo(Runnable o) {
            if (o instanceof PriorityTask) {
                PriorityTask other = (PriorityTask) o;
                int cmp = Integer.compare(this.priority, other.priority);
                return cmp != 0 ? cmp : Long.compare(this.seq, other.seq);
            }
            return 0;
        }
    }

    private class HtmlTask extends PriorityTask {
        final String tid;
        final int page;
        final int replyCount;

        HtmlTask(String tid, int page, int replyCount, int priority, long seq) {
            super(priority, seq);
            this.tid = tid;
            this.page = page;
            this.replyCount = replyCount;
        }

        @Override
        public void run() {
            mQueuedHtmlKeys.remove(ThreadPreloadCache.makeThreadKey(tid, page));
            try {
                waitIfPaused();
                if (!canPreloadNow()) return;

                ThreadPreloadCache cache = ThreadPreloadCache.getInstance();
                if (cache.hasFreshThreadPage(tid, page, replyCount)) {
                    if (priority < PRIORITY_BACKGROUND) {
                        ThreadPreloadCache.CacheEntry entry = cache.readThreadFromDisk(tid, page);
                        if (entry != null) preloadImagesForPage(entry.data, priority);
                    }
                    return;
                }

                waitForColdStart();
                long interval = priority < PRIORITY_BACKGROUND ? HTML_FAST_INTERVAL_MS : HTML_SLOW_INTERVAL_MS;
                long waitMs = (mLastHtmlFetchMs + interval) - System.currentTimeMillis();
                if (waitMs > 0) Thread.sleep(waitMs);
                mLastHtmlFetchMs = System.currentTimeMillis();

                waitIfPaused();
                if (!canPreloadNow()) return;

                String resp = OkHttpHelper.getInstance().get(
                        HiUtils.DetailListUrl + tid + "&page=" + page, PRELOAD_TAG, OkHttpHelper.FORCE_NETWORK);
                if (TextUtils.isEmpty(resp)) return;

                Document doc = Jsoup.parse(resp);
                if (!LoginHelper.checkLoggedin(doc)) {
                    mBackoffUntil = System.currentTimeMillis() + RATE_LIMIT_BACKOFF_MS;
                    return;
                }
                mConsecutiveErrors.set(0);
                mBackoffUntil = 0;

                DetailListBean data = HiParserThreadDetail.parse(HiApplication.getAppContext(), doc, tid, false);
                if (data != null && data.getCount() > 0) {
                    cache.putThreadPage(tid, data.getPage(), resp, data, replyCount);
                    preloadImagesForPage(data, priority);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                recordFailure(e);
                Logger.d("Preload failed tid=" + tid + " page=" + page + ": " + e.getMessage());
            }
        }
    }

    private class ImageTask extends PriorityTask {
        final String url;

        ImageTask(String url, int priority, long seq) {
            super(priority, seq);
            this.url = url;
        }

        @Override
        public void run() {
            try {
                waitIfPaused();
                ImageInfo info = ImageContainer.getImageInfo(url);
                if (info.isSuccess()) return;

                // Try Glide disk cache first with zero network / zero delay
                try {
                    File cached = Glide.with(HiApplication.getAppContext())
                            .download(url).onlyRetrieveFromCache(true).submit().get();
                    if (cached != null && cached.exists()) {
                        GlideImageJob.processImageFile(url, info, cached);
                        return;
                    }
                } catch (Exception ignored) {
                }

                if (!canPreloadNow()) return;
                waitForColdStart();
                synchronized (mImagePaceLock) {
                    long waitMs = (mLastImageFetchMs + IMAGE_INTERVAL_MS) - System.currentTimeMillis();
                    if (waitMs > 0) Thread.sleep(waitMs);
                    mLastImageFetchMs = System.currentTimeMillis();
                }
                waitIfPaused();
                if (!canPreloadNow()) return;

                File file = Glide.with(HiApplication.getAppContext()).download(url).submit().get();
                if (file != null && file.exists()) {
                    GlideImageJob.processImageFile(url, info, file);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception ignored) {
            } finally {
                mQueuedImages.remove(url);
            }
        }
    }
}
