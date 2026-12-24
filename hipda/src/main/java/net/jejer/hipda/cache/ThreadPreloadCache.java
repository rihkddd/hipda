package net.jejer.hipda.cache;

import android.content.ContentValues;
import android.database.Cursor;
import android.database.sqlite.SQLiteDatabase;
import android.os.Handler;
import android.os.Looper;
import android.text.TextUtils;

import net.jejer.hipda.bean.DetailBean;
import net.jejer.hipda.bean.DetailListBean;
import net.jejer.hipda.bean.HiSettingsHelper;
import net.jejer.hipda.bean.ThreadListBean;
import net.jejer.hipda.ui.HiApplication;
import net.jejer.hipda.utils.HiParserThreadDetail;
import net.jejer.hipda.utils.HiParserThreadList;
import net.jejer.hipda.utils.HiUtils;
import net.jejer.hipda.utils.Logger;

import org.jsoup.Jsoup;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Unified L1 (memory LRU) + L2 (SQLite HTML) cache for both forum lists and thread pages.
 */
public class ThreadPreloadCache {

    public static final long CACHE_TTL_MS = 7L * 24 * 60 * 60 * 1000;
    public static final int MAX_MEMORY_ENTRIES = 250;
    public static final int MAX_DISK_ENTRIES = 1500;

    public static final long PRELOAD_FRESH_TTL_MS = 15L * 60 * 1000;
    public static final long OPEN_SILENT_REFRESH_TTL_MS = 3L * 60 * 1000;
    private static final int FULL_PAGE_REPLY_COUNT = Integer.MAX_VALUE;
    private static final String GROUP_FORUM = "forum";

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
                return false;
            }
            return now - updatedAt > OPEN_SILENT_REFRESH_TTL_MS;
        }
    }

    public interface ThreadPageCallback {
        void onLoaded(CacheEntry entry);
    }

    public interface ForumListCallback {
        void onLoaded(ThreadListBean cachedList);
    }

    private static class SingletonHolder {
        static final ThreadPreloadCache INSTANCE = new ThreadPreloadCache();
    }

    public static ThreadPreloadCache getInstance() {
        return SingletonHolder.INSTANCE;
    }

    private final LRUCache<String, CacheEntry> mThreadMemCache = new LRUCache<>(MAX_MEMORY_ENTRIES);
    private final LRUCache<String, ThreadListBean> mForumMemCache = new LRUCache<>(20);
    private final Handler mMainHandler = new Handler(Looper.getMainLooper());
    private final ExecutorService mDiskExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "preload-cache-db");
        t.setPriority(Thread.NORM_PRIORITY);
        return t;
    });

    private ThreadPreloadCache() {
    }

    public static String makeThreadKey(String tid, int page) {
        return "t_" + tid + "_" + page;
    }

    public static String makeForumKey(int forumId) {
        int sort = HiSettingsHelper.getInstance().isSortByPostTime(forumId) ? 1 : 0;
        String bsType = forumId == HiUtils.FID_BS ? HiSettingsHelper.getInstance().getBSTypeId() : "";
        return "f_" + forumId + "_" + sort + "_" + bsType;
    }

    // ---- Thread page cache ----

    public CacheEntry getMemoryOnly(String tid, int page) {
        if (TextUtils.isEmpty(tid) || page <= 0) {
            return null;
        }
        CacheEntry entry = mThreadMemCache.get(makeThreadKey(tid, page));
        return (entry != null && !entry.isExpired(System.currentTimeMillis())) ? entry : null;
    }

    /**
     * Unified thread page loader: invokes callback synchronously on L1 hit, or reads L2 asynchronously.
     */
    public void loadThreadPage(String tid, int page, ThreadPageCallback callback) {
        if (callback == null) {
            return;
        }
        CacheEntry mem = getMemoryOnly(tid, page);
        if (mem != null && mem.data != null && mem.data.getCount() > 0) {
            callback.onLoaded(mem);
            return;
        }
        mDiskExecutor.execute(() -> {
            CacheEntry entry = readThreadFromDisk(tid, page);
            mMainHandler.post(() -> callback.onLoaded(entry));
        });
    }

    public CacheEntry readThreadFromDisk(String tid, int page) {
        if (TextUtils.isEmpty(tid) || page <= 0) {
            return null;
        }
        CacheEntry mem = getMemoryOnly(tid, page);
        if (mem != null) {
            return mem;
        }
        String key = makeThreadKey(tid, page);
        DiskRow row = queryDiskRow(key);
        if (row == null || TextUtils.isEmpty(row.html) || System.currentTimeMillis() - row.updatedAt > CACHE_TTL_MS) {
            return null;
        }
        try {
            DetailListBean data = HiParserThreadDetail.parse(
                    HiApplication.getAppContext(), Jsoup.parse(row.html), tid, false);
            if (data != null && data.getCount() > 0) {
                CacheEntry entry = new CacheEntry(data, row.updatedAt, row.replyCount);
                mThreadMemCache.put(key, entry);
                touchAccessTime(key);
                return entry;
            }
        } catch (Exception e) {
            Logger.e(e);
        }
        return null;
    }

    public boolean hasFreshThreadPage(String tid, int page, int knownReplyCount) {
        if (TextUtils.isEmpty(tid) || page <= 0) {
            return false;
        }
        long now = System.currentTimeMillis();
        String key = makeThreadKey(tid, page);

        CacheEntry mem = mThreadMemCache.get(key);
        if (mem != null) {
            return isEntryFresh(mem.updatedAt, mem.replyCount, knownReplyCount, now);
        }

        DiskRow meta = queryDiskMeta(key);
        return meta != null && isEntryFresh(meta.updatedAt, meta.replyCount, knownReplyCount, now);
    }

    public void putThreadPage(String tid, int page, String html, DetailListBean data, int knownReplyCount) {
        if (TextUtils.isEmpty(tid) || page <= 0 || data == null || data.getCount() == 0) {
            return;
        }
        long now = System.currentTimeMillis();
        int replyCount = knownReplyCount;
        if (data.getPage() > 0 && data.getLastPage() > data.getPage()) {
            replyCount = FULL_PAGE_REPLY_COUNT;
        } else if (replyCount < 0 && data.getPage() == data.getLastPage() && data.getCount() > 0) {
            DetailBean lastPost = data.getAll().get(data.getCount() - 1);
            if (lastPost != null && lastPost.getFloor() > 0) {
                replyCount = lastPost.getFloor() - 1;
            }
        }
        String key = makeThreadKey(tid, page);
        mThreadMemCache.put(key, new CacheEntry(data, now, replyCount));
        if (!TextUtils.isEmpty(html)) {
            writeDiskRowAsync(key, tid, html, replyCount, now);
        }
    }

    public void invalidateThread(String tid) {
        if (TextUtils.isEmpty(tid)) {
            return;
        }
        String prefix = "t_" + tid + "_";
        for (Map.Entry<String, CacheEntry> entry : mThreadMemCache.getAll()) {
            if (entry.getKey().startsWith(prefix)) {
                mThreadMemCache.remove(entry.getKey());
            }
        }
        mDiskExecutor.execute(() -> {
            try {
                SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getWritableDatabase();
                db.delete(ThreadPreloadDBHelper.TABLE_NAME,
                        ThreadPreloadDBHelper.COL_GROUP_ID + " = ?", new String[]{tid});
            } catch (Exception e) {
                Logger.e(e);
            }
        });
    }

    // ---- Forum list cache ----

    public void loadForumList(String cacheKey, ForumListCallback callback) {
        if (callback == null) {
            return;
        }
        ThreadListBean mem = !TextUtils.isEmpty(cacheKey) ? mForumMemCache.get(cacheKey) : null;
        if (mem != null && !mem.getThreads().isEmpty()) {
            callback.onLoaded(mem);
            return;
        }
        mDiskExecutor.execute(() -> {
            ThreadListBean result = readForumFromDisk(cacheKey);
            mMainHandler.post(() -> callback.onLoaded(result));
        });
    }

    public void putForumList(String cacheKey, String html, ThreadListBean data) {
        if (TextUtils.isEmpty(cacheKey) || data == null || !data.isParsed() || data.getThreads().isEmpty()) {
            return;
        }
        mForumMemCache.put(cacheKey, data);
        if (!TextUtils.isEmpty(html)) {
            writeDiskRowAsync(cacheKey, GROUP_FORUM, html, -1, System.currentTimeMillis());
        }
    }

    private ThreadListBean readForumFromDisk(String cacheKey) {
        if (TextUtils.isEmpty(cacheKey)) {
            return null;
        }
        DiskRow row = queryDiskRow(cacheKey);
        if (row == null || TextUtils.isEmpty(row.html) || System.currentTimeMillis() - row.updatedAt > CACHE_TTL_MS) {
            return null;
        }
        try {
            ThreadListBean data = HiParserThreadList.parse(
                    HiApplication.getAppContext(), Jsoup.parse(row.html), false);
            if (data != null && data.isParsed() && !data.getThreads().isEmpty()) {
                mForumMemCache.put(cacheKey, data);
                touchAccessTime(cacheKey);
                return data;
            }
        } catch (Exception e) {
            Logger.e(e);
        }
        return null;
    }

    // ---- Maintenance ----

    public void clearMemory() {
        mThreadMemCache.clear();
        mForumMemCache.clear();
    }

    public void clear() {
        clearMemory();
        mDiskExecutor.execute(() -> {
            try {
                SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getWritableDatabase();
                db.delete(ThreadPreloadDBHelper.TABLE_NAME, null, null);
            } catch (Exception e) {
                Logger.e(e);
            }
        });
    }

    public void cleanup() {
        mDiskExecutor.execute(() -> {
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

    // ---- Internal SQLite helpers ----

    private boolean isEntryFresh(long updatedAt, int cachedReplyCount, int knownReplyCount, long now) {
        if (now - updatedAt > CACHE_TTL_MS) {
            return false;
        }
        if (cachedReplyCount == FULL_PAGE_REPLY_COUNT) {
            return true;
        }
        if (knownReplyCount >= 0 && cachedReplyCount >= 0) {
            return knownReplyCount <= cachedReplyCount;
        }
        return now - updatedAt <= PRELOAD_FRESH_TTL_MS;
    }

    private void writeDiskRowAsync(String key, String groupId, String html, int replyCount, long now) {
        mDiskExecutor.execute(() -> {
            try {
                SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getWritableDatabase();
                ContentValues values = new ContentValues();
                values.put(ThreadPreloadDBHelper.COL_CACHE_KEY, key);
                values.put(ThreadPreloadDBHelper.COL_GROUP_ID, groupId);
                values.put(ThreadPreloadDBHelper.COL_HTML, html);
                values.put(ThreadPreloadDBHelper.COL_REPLY_COUNT, replyCount);
                values.put(ThreadPreloadDBHelper.COL_UPDATED_AT, now);
                values.put(ThreadPreloadDBHelper.COL_ACCESSED_AT, now);
                db.insertWithOnConflict(ThreadPreloadDBHelper.TABLE_NAME, null, values, SQLiteDatabase.CONFLICT_REPLACE);
            } catch (Exception e) {
                Logger.e(e);
            }
        });
    }

    private void touchAccessTime(String key) {
        long now = System.currentTimeMillis();
        mDiskExecutor.execute(() -> {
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

    private DiskRow queryDiskRow(String key) {
        return queryDisk(key, true);
    }

    private DiskRow queryDiskMeta(String key) {
        return queryDisk(key, false);
    }

    private DiskRow queryDisk(String key, boolean includeHtml) {
        String[] cols = includeHtml
                ? new String[]{ThreadPreloadDBHelper.COL_HTML, ThreadPreloadDBHelper.COL_UPDATED_AT, ThreadPreloadDBHelper.COL_REPLY_COUNT}
                : new String[]{ThreadPreloadDBHelper.COL_UPDATED_AT, ThreadPreloadDBHelper.COL_REPLY_COUNT};
        Cursor cursor = null;
        try {
            SQLiteDatabase db = ThreadPreloadDBHelper.getHelper().getReadableDatabase();
            cursor = db.query(ThreadPreloadDBHelper.TABLE_NAME, cols,
                    ThreadPreloadDBHelper.COL_CACHE_KEY + " = ?", new String[]{key},
                    null, null, null);
            if (cursor != null && cursor.moveToFirst()) {
                if (includeHtml) {
                    return new DiskRow(cursor.getString(0), cursor.getLong(1), cursor.getInt(2));
                } else {
                    return new DiskRow(null, cursor.getLong(0), cursor.getInt(1));
                }
            }
        } catch (Exception e) {
            Logger.e(e);
        } finally {
            if (cursor != null) {
                cursor.close();
            }
        }
        return null;
    }

    private static class DiskRow {
        final String html;
        final long updatedAt;
        final int replyCount;

        DiskRow(String html, long updatedAt, int replyCount) {
            this.html = html;
            this.updatedAt = updatedAt;
            this.replyCount = replyCount;
        }
    }
}
