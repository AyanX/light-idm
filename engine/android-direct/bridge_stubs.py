"""Generate compile-time signatures for the 1DM+ 18.2 bridge.

The APK supplies these classes. The build packages only the new bridge classes.
"""

from pathlib import Path
import sys


STUBS = {
    "i/gi.java": """
package i;
public interface gi {
    boolean ۦۗۧ();
    interface a {
        cP ۦۖۙ(String directory, String name, long offset) throws mh;
        void ۦۖۚ(int part, long bytes, long partSize, long completed, long total, long delta);
    }
}
""",
    "i/hi.java": """
package i;
import android.content.Context;
import com.aspsine.multithreaddownload.DownloadInfo;
import com.aspsine.multithreaddownload.db.ThreadInfo;
import java.util.concurrent.atomic.AtomicInteger;
public abstract class hi implements gi {
    public gi.a ۦۖۛ;
    public DownloadInfo ۦۖۤ;
    public ThreadInfo ۦۖۚ;
    public AtomicInteger ۦۖۙ;
    public String ۦۖۧ;
    public abstract Context ۦۖۘ();
    public abstract void ۦۖۥ() throws mh;
    public abstract void ۦۖۨ() throws mh;
    public abstract void ۦۗ۟(ThreadInfo part, DownloadInfo info);
}
""",
    "i/qj.java": """
package i;
import com.aspsine.multithreaddownload.DownloadInfo;
import idm.internet.download.manager.engine.NativeDownload;
public abstract class qj implements gi.a {
    public DownloadInfo ۦۖ۟;
    public String ۦۖۛ;
    public Mc ۦۖۚ;
    public volatile NativeDownload.Plan rustDownloadPlan;
}
""",
    "i/Mc.java": """
package i;
import com.aspsine.multithreaddownload.db.ThreadInfo;
import java.util.List;
public abstract class Mc {
    public abstract List<ThreadInfo> ۦۚ۫(String id);
}
""",
    "i/mh.java": """
package i;
public class mh extends Exception {
    public mh(int status, Throwable cause) { super(cause); }
}
""",
    "i/cP.java": """
package i;
import java.io.Closeable;
import java.io.RandomAccessFile;
public abstract class cP implements Closeable {
    public abstract RandomAccessFile ۦۖۨ();
    public abstract aP ۦۖ۫();
}
""",
    "i/aP.java": """
package i;
public class aP {
    public p4 ۦۖ۠;
}
""",
    "i/p4.java": """
package i;
import android.os.ParcelFileDescriptor;
public class p4 extends ParcelFileDescriptor.AutoCloseOutputStream {
    public p4(ParcelFileDescriptor fd) { super(fd); }
}
""",
    "i/TJ.java": """
package i;
import java.net.Proxy;
public class TJ {
    public Proxy ۦۖ۫;
}
""",
    "i/aQ.java": """
package i;
import java.net.URL;
import java.util.TreeMap;
public class aQ {
    public static class a {
        public TreeMap<String, String> ۦۖ۬;
        public a ۦۖۡ(URL url) { throw new UnsupportedOperationException(); }
        public a ۦۖۨ(String name, String value) { throw new UnsupportedOperationException(); }
    }
}
""",
    "i/UZ.java": """
package i;
import android.content.Context;
import java.net.URL;
public class UZ {
    public static URL ۥۢۖۗ(String url) { throw new UnsupportedOperationException(); }
    public static Context ۦ۟ۗ() { throw new UnsupportedOperationException(); }
    public static String ۦ۠ۢ(String url) { throw new UnsupportedOperationException(); }
    public static boolean ۦ۬ۙۗ(String url) { throw new UnsupportedOperationException(); }
    public static String ۦۡ۫(Context context) { throw new UnsupportedOperationException(); }
    public static void ۥۙۙ(URL url, aQ.a request, String agent) { throw new UnsupportedOperationException(); }
    public static String ۦۧۢ(String url) { throw new UnsupportedOperationException(); }
    public static TJ ۦۨۙ(boolean useProxy) { throw new UnsupportedOperationException(); }
}
""",
    "com/aspsine/multithreaddownload/DownloadInfo.java": """
package com.aspsine.multithreaddownload;
import java.util.Map;
public abstract class DownloadInfo {
    public abstract boolean ۦۢۛ();
    public abstract boolean ۥۡۧۗ();
    public abstract boolean ۦۤۧۗ();
    public abstract boolean ۦ۠ۜ();
    public abstract String ۦۛۢ();
    public abstract String ۦۗۛ();
    public abstract String ۦۘۗ();
    public abstract String ۦۗۢ();
    public abstract String ۦۙۖ();
    public abstract String O();
    public abstract long ۦۘۤ();
    public abstract long ۦۘ۠();
    public abstract int ۦۗۚ();
    public abstract int ۦۚۘ();
    public abstract int ۦۛۗ();
    public abstract int ۦۚۤ();
    public abstract Map<String, String> ۦۖۗ();
    public abstract DownloadInfo ۦۨ۟(int parts);
    public abstract DownloadInfo ۦۦۚ(long total);
    public abstract DownloadInfo ۦۥۜ(long bytes);
}
""",
    "com/aspsine/multithreaddownload/db/ThreadInfo.java": """
package com.aspsine.multithreaddownload.db;
public class ThreadInfo {
    public ThreadInfo(int part, String id, long start, long end, long bytes, long size) {}
    public long ۦۖۖ() { throw new UnsupportedOperationException(); }
    public long ۦۖۥ() { throw new UnsupportedOperationException(); }
    public long ۦۖۦ() { throw new UnsupportedOperationException(); }
    public int ۦۖۧ() { throw new UnsupportedOperationException(); }
    public String ۦۗ۬() { throw new UnsupportedOperationException(); }
    public ThreadInfo ۦۗۜ(long size) { throw new UnsupportedOperationException(); }
    public ThreadInfo ۦۗۨ(long end) { throw new UnsupportedOperationException(); }
    public ThreadInfo ۦۗۥ(long bytes) { throw new UnsupportedOperationException(); }
}
""",
}


def main():
    destination = Path(sys.argv[1])
    for name, source in STUBS.items():
        output = destination / name
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(source.lstrip(), encoding="utf-8")


if __name__ == "__main__":
    main()

