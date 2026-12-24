package net.jejer.hipda.cache;

import android.content.Context;
import android.database.sqlite.SQLiteDatabase;
import android.database.sqlite.SQLiteOpenHelper;

import net.jejer.hipda.ui.HiApplication;

/**
 * Single-table SQLite helper for persistent HTML cache (both forum lists and thread pages).
 */
public class ThreadPreloadDBHelper extends SQLiteOpenHelper {

    private static final int DATABASE_VERSION = 1;
    private static final String DATABASE_NAME = "page_cache.db";

    public static final String TABLE_NAME = "PageCache";
    public static final String COL_CACHE_KEY = "cache_key";
    public static final String COL_GROUP_ID = "group_id";
    public static final String COL_HTML = "html";
    public static final String COL_REPLY_COUNT = "reply_count";
    public static final String COL_UPDATED_AT = "updated_at";
    public static final String COL_ACCESSED_AT = "accessed_at";

    private static final String TABLE_CREATE =
            "CREATE TABLE IF NOT EXISTS " + TABLE_NAME + " (" +
                    COL_CACHE_KEY + " TEXT PRIMARY KEY, " +
                    COL_GROUP_ID + " TEXT NOT NULL, " +
                    COL_HTML + " TEXT NOT NULL, " +
                    COL_REPLY_COUNT + " INTEGER DEFAULT -1, " +
                    COL_UPDATED_AT + " INTEGER NOT NULL, " +
                    COL_ACCESSED_AT + " INTEGER NOT NULL);";

    private static final String INDEX_GROUP_CREATE =
            "CREATE INDEX IF NOT EXISTS idx_page_cache_group ON " + TABLE_NAME + " (" + COL_GROUP_ID + ");";

    private static final String INDEX_ACCESSED_CREATE =
            "CREATE INDEX IF NOT EXISTS idx_page_cache_accessed ON " + TABLE_NAME + " (" + COL_ACCESSED_AT + ");";

    private static ThreadPreloadDBHelper sInstance;

    private ThreadPreloadDBHelper(Context context) {
        super(context, DATABASE_NAME, null, DATABASE_VERSION);
    }

    public static synchronized ThreadPreloadDBHelper getHelper() {
        if (sInstance == null) {
            sInstance = new ThreadPreloadDBHelper(HiApplication.getAppContext());
        }
        return sInstance;
    }

    @Override
    public void onCreate(SQLiteDatabase db) {
        db.execSQL(TABLE_CREATE);
        db.execSQL(INDEX_GROUP_CREATE);
        db.execSQL(INDEX_ACCESSED_CREATE);
    }

    @Override
    public void onUpgrade(SQLiteDatabase db, int oldVersion, int newVersion) {
        db.execSQL("DROP TABLE IF EXISTS " + TABLE_NAME);
        onCreate(db);
    }

    @Override
    public void onDowngrade(SQLiteDatabase db, int oldVersion, int newVersion) {
        onUpgrade(db, oldVersion, newVersion);
    }
}
