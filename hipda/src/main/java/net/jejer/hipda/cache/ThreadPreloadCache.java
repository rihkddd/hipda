package net.jejer.hipda.cache;

import android.content.ContentValues;
import android.database.Cursor;
import android.database.sqlite.SQLiteDatabase;
import android.text.TextUtils;

import net.jejer.hipda.bean.DetailBean;
import net.jejer.hipda.bean.DetailListBean;
import net.jejer.hipda.ui.HiApplication;
import net.jejer.hipda.utils.HiParserThreadDetail;
import net.jejer.hipda.utils.Logger;

import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Multi-tier (L1 memory + L2 SQLite disk) cache for preloaded thread pages.
 */
public class ThreadPreloadCache {

    // Long-lived disk/memory eviction policy: 7 days TTL, up to 1500 cached pages on disk.
    public static final long CACHE_TTL_MS = 7L * 24 * 60 * 60 * 1000;
    public static final int MAX_MEMORY_ENTRIES = 250;
    public static final int MAX_DISK_ENTRIES = 1500;

    // Freshness thresholds (maximize cache reuse to minimize server load)
    public static final long PRELOAD_FRESH_TTL_MS = 15L * 60 * 1000;
    public static final long OPEN_SILENT_REFRESH_TTL_MS = 3L * 60 * 1000;
    private static final int FULL_PAGE_REPLY_COUNT = Integer.MAX_VALUE;

    public static class CacheEntry {
        public final DetailListBean data;
        public final long updatedAt;
        public final int replyCount;

        public CacheEntry(DetailListBean data, long updatedAt, int replyCount) {
            this.data = data;
            this.updatedAt = updatedAt;
            this.replyCount = replyCount;
        }

        public boolean isExpired(long now) {
            return now - updatedAt > CACHE_TTL_MS;
        }

        public boolean needsSilentRefresh(long now) {
            if (data != null && data.getPage() > 0 && data.getLastPage() > data.getPage()) {
                // Full non-last page rarely changes; skip silent background refresh
                return false;
            }
            return now - updatedAt > OPEN_SILENT_REFRESH_TTL_MS;
        }
    }

    private static class SingletonHolder {
        static final ThreadPreloadCache INSTANCE = new ThreadPreloadCache();
    }

    public static ThreadPreloadCache getInstance() {
        return SingletonHolder.INSTANCE;
    }

    private final LRUCache<String, CacheEntry> mMemoryCache = new LRUCache<>(MAX_MEMORY_ENTRIES);
    private final ExecutorService mDiskWriter = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "thread-cache-disk");
        t.setPriority(Thread.MIN_PRIORITY);
        return t;
    });

    private ThreadPreloadCache() {
    }

    public static String makeKey(String tid, int page) {
        return tid + "_" + page;
    }

    /**
     * Fast, non-blocking L1 memory-only lookup safe to call on the UI thread.
     */
    public CacheEntry getMemoryOnly(String tid, int page) {
        if (TextUtils.isEmpty(tid) || page <= 0) {
            return null;
        }
        String key = makeKey(tid, page);
        CacheEntry entry = mMemoryCache.get(key);
        if (entry != null) {
            if (entry.isExpired(System.currentTimeMillis())) {
                return null;
            }
            return entry;
        }
        return null;
    }

    /**
     * Full lookup: L1 memory cache -> L2 SQLite disk cache (parses HTML off UI thread).
     */
    public CacheEntry get(String tid, int page) {
        if (TextUtils.isEmpty(tid) || page <= 0) {
            return null;
        }
        CacheEntry memEntry = getMemoryOnly(tid, page);
        if (memEntry != null) {
            return memEntry;
        }

        String key = makeKey(tid, page);
        String html = null;
        long updatedAt = 0;
        int replyCount = -1;
        long now = System.currentTimeMillis();

        Cursor cursor = null;
        try {
            SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getReadableDatabase();
            cursor = db.query(
                    ThreadPreloadDBHelper.TABLE_NAME,
                    new String[]{
                            ThreadPreloadDBHelper.COL_HTML,
                            ThreadPreloadDBHelper.COL_UPDATED_AT,
                            ThreadPreloadDBHelper.COL_REPLY_COUNT
                    },
                    ThreadPreloadDBHelper.COL_CACHE_KEY + " = ?",
                    new String[]{key},
                    null, null, null);
            if (cursor != null && cursor.moveToFirst()) {
                html = cursor.getString(0);
                updatedAt = cursor.getLong(1);
                replyCount = cursor.getInt(2);
            }
        } catch (Exception e) {
            Logger.e(e);
        } finally {
            if (cursor != null) {
                cursor.close();
            }
        }

        if (TextUtils.isEmpty(html) || now - updatedAt > CACHE_TTL_MS) {
            return null;
        }

        try {
            Document doc = Jsoup.parse(html);
            DetailListBean data = HiParserThreadDetail.parse(HiApplication.getAppContext(), doc, tid, false);
            if (data != null && data.getCount() > 0) {
                CacheEntry entry = new CacheEntry(data, updatedAt, replyCount);
                mMemoryCache.put(key, entry);
                touchDiskAccessTime(key, now);
                return entry;
            }
        } catch (Exception e) {
            Logger.e(e);
        }
        return null;
    }

    /**
     * Checks whether a fresh cached entry already exists (in L1 or L2) without parsing HTML.
     * Used by the background preloader to avoid redundant network requests.
     */
    public boolean hasFreshEntry(String tid, int page, int knownReplyCount) {
        if (TextUtils.isEmpty(tid) || page <= 0) {
            return false;
        }
        long now = System.currentTimeMillis();
        String key = makeKey(tid, page);

        CacheEntry memEntry = mMemoryCache.get(key);
        if (memEntry != null) {
            return isEntryFresh(memEntry.updatedAt, memEntry.replyCount, knownReplyCount, now);
        }

        Cursor cursor = null;
        try {
            SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getReadableDatabase();
            cursor = db.query(
                    ThreadPreloadDBHelper.TABLE_NAME,
                    new String[]{
                            ThreadPreloadDBHelper.COL_UPDATED_AT,
                            ThreadPreloadDBHelper.COL_REPLY_COUNT
                    },
                    ThreadPreloadDBHelper.COL_CACHE_KEY + " = ?",
                    new String[]{key},
                    null, null, null);
            if (cursor != null && cursor.moveToFirst()) {
                long updatedAt = cursor.getLong(0);
                int cachedReplyCount = cursor.getInt(1);
                return isEntryFresh(updatedAt, cachedReplyCount, knownReplyCount, now);
            }
        } catch (Exception e) {
            Logger.e(e);
        } finally {
            if (cursor != null) {
                cursor.close();
            }
        }
        return false;
    }

    private boolean isEntryFresh(long updatedAt, int cachedReplyCount, int knownReplyCount, long now) {
        if (now - updatedAt > CACHE_TTL_MS) {
            return false;
        }
        // Full non-last page is immutable for new replies; reuse within TTL
        if (cachedReplyCount == FULL_PAGE_REPLY_COUNT) {
            return true;
        }
        // When thread list reports the latest reply count, reuse cache if no new replies arrived
        if (knownReplyCount >= 0 && cachedReplyCount >= 0) {
            return knownReplyCount <= cachedReplyCount;
        }
        // Fallback when reply count is unknown
        return now - updatedAt <= PRELOAD_FRESH_TTL_MS;
    }

    /**
     * Stores a parsed page in L1 immediately and persists raw HTML to L2 asynchronously.
     */
    public void put(String tid, int page, String html, DetailListBean data, int knownReplyCount) {
        if (TextUtils.isEmpty(tid) || page <= 0 || data == null || data.getCount() == 0) {
            return;
        }
        long now = System.currentTimeMillis();
        int replyCount = knownReplyCount;
        if (data.getPage() > 0 && data.getLastPage() > data.getPage()) {
            // Non-last page is already full; new replies land on later pages
            replyCount = FULL_PAGE_REPLY_COUNT;
        } else if (replyCount < 0 && data.getPage() == data.getLastPage() && data.getCount() > 0) {
            DetailBean lastPost = data.getAll().get(data.getCount() - 1);
            if (lastPost != null && lastPost.getFloor() > 0) {
                replyCount = lastPost.getFloor() - 1;
            }
        }

        String key = makeKey(tid, page);
        mMemoryCache.put(key, new CacheEntry(data, now, replyCount));

        if (!TextUtils.isEmpty(html)) {
            final int finalReplyCount = replyCount;
            mDiskWriter.execute(() -> {
                try {
                    SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getWritableDatabase();
                    ContentValues values = new ContentValues();
                    values.put(ThreadPreloadDBHelper.COL_CACHE_KEY, key);
                    values.put(ThreadPreloadDBHelper.COL_TID, tid);
                    values.put(ThreadPreloadDBHelper.COL_PAGE, page);
                    values.put(ThreadPreloadDBHelper.COL_HTML, html);
                    values.put(ThreadPreloadDBHelper.COL_REPLY_COUNT, finalReplyCount);
                    values.put(ThreadPreloadDBHelper.COL_UPDATED_AT, now);
                    values.put(ThreadPreloadDBHelper.COL_ACCESSED_AT, now);
                    db.insertWithOnConflict(ThreadPreloadDBHelper.TABLE_NAME, null, values, SQLiteDatabase.CONFLICT_REPLACE);
                } catch (Exception e) {
                    Logger.e(e);
                }
            });
        }
    }

    private void touchDiskAccessTime(String key, long now) {
        mDiskWriter.execute(() -> {
            try {
                SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getWritableDatabase();
                ContentValues values = new ContentValues();
                values.put(ThreadPreloadDBHelper.COL_ACCESSED_AT, now);
                db.update(ThreadPreloadDBHelper.TABLE_NAME, values,
                        ThreadPreloadDBHelper.COL_CACHE_KEY + " = ?", new String[]{key});
            } catch (Exception e) {
                Logger.e(e);
            }
        });
    }

    public void invalidate(String tid) {
        if (TextUtils.isEmpty(tid)) {
            return;
        }
        // Clear matching entries from memory by rebuilding? LRUCache doesn't have remove, so we clear or overwrite.
        // We can remove via a new remove method on LRUCache or clear entries with matching prefix.
        String prefix = tid + "_";
        for (java.util.Map.Entry<String, CacheEntry> entry : mMemoryCache.getAll()) {
            if (entry.getKey().startsWith(prefix)) {
                mMemoryCache.remove(entry.getKey());
            }
        }
        mDiskWriter.execute(() -> {
            try {
                SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getWritableDatabase();
                db.delete(ThreadPreloadDBHelper.TABLE_NAME,
                        ThreadPreloadDBHelper.COL_TID + " = ?", new String[]{tid});
            } catch (Exception e) {
                Logger.e(e);
            }
        });
    }

    public void invalidatePage(String tid, int page) {
        if (TextUtils.isEmpty(tid) || page <= 0) {
            return;
        }
        String key = makeKey(tid, page);
        mMemoryCache.remove(key);
        mDiskWriter.execute(() -> {
            try {
                SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getWritableDatabase();
                db.delete(ThreadPreloadDBHelper.TABLE_NAME,
                        ThreadPreloadDBHelper.COL_CACHE_KEY + " = ?", new String[]{key});
            } catch (Exception e) {
                Logger.e(e);
            }
        });
    }

    public void clearMemory() {
        mMemoryCache.clear();
    }

    public void clear() {
        mMemoryCache.clear();
        mDiskWriter.execute(() -> {
            try {
                SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getWritableDatabase();
                db.delete(ThreadPreloadDBHelper.TABLE_NAME, null, null);
            } catch (Exception e) {
                Logger.e(e);
            }
        });
    }

    /**
     * Evicts expired (> 7 days) and excess (> MAX_DISK_ENTRIES) cached pages by LRU accessed_at.
     */
    public void cleanup() {
        mDiskWriter.execute(() -> {
            try {
                SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getWritableDatabase();
                long expireBefore = System.currentTimeMillis() - CACHE_TTL_MS;
                db.delete(ThreadPreloadDBHelper.TABLE_NAME,
                        ThreadPreloadDBHelper.COL_UPDATED_AT + " < ?",
                        new String[]{String.valueOf(expireBefore)});

                db.execSQL("DELETE FROM " + ThreadPreloadDBHelper.TABLE_NAME +
                        " WHERE " + ThreadPreloadDBHelper.COL_CACHE_KEY + " NOT IN (" +
                        "SELECT " + ThreadPreloadDBHelper.COL_CACHE_KEY +
                        " FROM " + ThreadPreloadDBHelper.TABLE_NAME +
                        " ORDER BY " + ThreadPreloadDBHelper.COL_ACCESSED_AT + " DESC" +
                        " LIMIT " + MAX_DISK_ENTRIES + ")");
            } catch (Exception e) {
                Logger.e(e);
            }
        });
    }
}
