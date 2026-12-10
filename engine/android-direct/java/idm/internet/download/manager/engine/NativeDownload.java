package idm.internet.download.manager.engine;

import android.content.Context;
import android.os.ParcelFileDescriptor;
import android.util.Log;
import com.aspsine.multithreaddownload.DownloadInfo;
import com.aspsine.multithreaddownload.db.ThreadInfo;
import i.TJ;
import i.UZ;
import i.aQ;
import i.cP;
import i.gi;
import i.hi;
import i.mh;
import i.qj;
import java.io.File;
import java.io.FileDescriptor;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

public final class NativeDownload {
    private static final String LOG_TAG = "RustDownload";
    private static boolean initialized;

    public static final class Plan {
        private final File checkpoint;
        private final URL url;
        private final int parts;

        private Plan(File checkpoint, URL url, int parts) {
            this.checkpoint = checkpoint;
            this.url = url;
            this.parts = parts;
        }
    }

    public interface Progress {
        long update(long bytes, long total) throws mh;
    }

    private NativeDownload() {}

    private static synchronized void initialize() throws IOException, GeneralSecurityException {
        if (initialized) {
            return;
        }
        System.loadLibrary("rust_download");
        TrustManagerFactory factory = TrustManagerFactory.getInstance(
                TrustManagerFactory.getDefaultAlgorithm());
        factory.init((java.security.KeyStore) null);
        ArrayList<byte[]> roots = new ArrayList<>();
        for (TrustManager manager : factory.getTrustManagers()) {
            if (manager instanceof X509TrustManager) {
                for (X509Certificate issuer : ((X509TrustManager) manager).getAcceptedIssuers()) {
                    roots.add(issuer.getEncoded());
                }
            }
        }
        configureTrust(roots.toArray(new byte[0][]));
        initialized = true;
    }

    public static List<ThreadInfo> prepare(qj controller, long size, AtomicBoolean resumed,
            List<?> suppliedParts, AtomicInteger workers, boolean specialRequest) {
        controller.rustDownloadPlan = null;
        DownloadInfo info = controller.ۦۖ۟;
        if ((suppliedParts != null && !suppliedParts.isEmpty()) || info.ۥۡۧۗ()) {
            return stock("existing segment list");
        }
        if (info.ۦۢۛ() || info.ۦۤۧۗ()) {
            return stock("special download type");
        }
        try {
            URL url = UZ.ۥۢۖۗ(info.ۦۛۢ());
            if (!direct(info, url)) {
                return stock("proxy or unsupported URL");
            }
            Context context = UZ.ۦ۟ۗ();
            File checkpoint = checkpoint(context, controller.ۦۖۛ);
            List<ThreadInfo> saved = controller.ۦۖۚ.ۦۚ۫(controller.ۦۖۛ);
            boolean existing = saved != null && !saved.isEmpty();
            if ((existing && saved.size() != 1)
                    || (!checkpoint.isFile() && info.ۦۘۤ() > 0)) {
                return stock("existing 1DM download state");
            }
            ThreadInfo part = existing ? saved.get(0)
                    : new ThreadInfo(0, controller.ۦۖۛ, 0L, size > 0 ? size - 1 : size, 0L, size);
            if (part.ۦۖۖ() != 0 || part.ۦۖۧ() != 0 || !empty(part.ۦۗ۬())
                    || (!checkpoint.isFile() && part.ۦۖۦ() > 0)) {
                return stock("existing 1DM part state");
            }

            initialize();
            int configured = info.ۦۚۘ();
            if (configured <= 1 && checkpoint.isFile()) {
                configured = 0;
            } else if (configured <= 0) {
                configured = 10;
            }
            controller.rustDownloadPlan = new Plan(checkpoint, url, configured);
            info.ۦۨ۟(1);
            workers.set(1);
            resumed.set(existing);
            ArrayList<ThreadInfo> result = new ArrayList<>(1);
            result.add(part);
            Log.i(LOG_TAG, "Rust job prepared, configured parts " + configured
                    + ", limit " + speedLimitBytes(info) + " bytes/s (0 means unlimited)");
            return result;
        } catch (IOException | GeneralSecurityException | LinkageError | RuntimeException error) {
            return stock("Rust setup failed with " + error.getClass().getSimpleName());
        }
    }

    private static List<ThreadInfo> stock(String reason) {
        Log.i(LOG_TAG, "1DM job selected, " + reason);
        return null;
    }

    private static void traceTransfer(boolean ranged, boolean quic, int streams) {
        Log.i(LOG_TAG, "Rust transfer mode " + (ranged ? "ranges" : "sequential")
                + ", streams " + streams + ", protocol " + (quic ? "HTTP/3 QUIC" : "HTTP/1.1"));
    }

    private static boolean direct(DownloadInfo info, URL url) throws IOException {
        if (url == null || url.getUserInfo() != null
                || !("http".equals(url.getProtocol()) || "https".equals(url.getProtocol()))) {
            return false;
        }
        TJ client = UZ.ۦۨۙ(info.ۦ۠ۜ());
        if (client != null && client.ۦۖ۫ != null) {
            return client.ۦۖ۫.type() == Proxy.Type.DIRECT;
        }
        ProxySelector selector = ProxySelector.getDefault();
        if (selector != null) {
            try {
                for (Proxy proxy : selector.select(url.toURI())) {
                    if (proxy.type() != Proxy.Type.DIRECT) {
                        return false;
                    }
                }
            } catch (java.net.URISyntaxException error) {
                throw new IOException(error);
            }
        }
        return true;
    }

    private static File checkpoint(Context context, String id)
            throws IOException, GeneralSecurityException {
        File directory = new File(context.getFilesDir(), "rust-downloads");
        if (!directory.isDirectory() && !directory.mkdirs() && !directory.isDirectory()) {
            throw new IOException("Could not create Rust download state directory");
        }
        byte[] hash = MessageDigest.getInstance("SHA-256").digest(id.getBytes(StandardCharsets.UTF_8));
        StringBuilder name = new StringBuilder();
        for (byte value : hash) {
            name.append(Character.forDigit((value >> 4) & 15, 16));
            name.append(Character.forDigit(value & 15, 16));
        }
        return new File(directory, name.append(".state").toString());
    }

    public static boolean run(hi worker) throws mh {
        if (!(worker.ۦۖۛ instanceof qj) || ((gi) worker).ۦۗۧ()) {
            return false;
        }
        Plan plan = ((qj) worker.ۦۖۛ).rustDownloadPlan;
        if (plan == null) {
            return false;
        }
        DownloadInfo info = worker.ۦۖۤ;
        worker.ۦۖۥ();
        worker.ۦۖۨ();
        boolean completed = false;
        try {
            long bytes;
            try (cP destination = worker.ۦۖۛ.ۦۖۙ(info.ۦۗۛ(), info.ۦۘۗ(), 0L);
                    ParcelFileDescriptor fd = ParcelFileDescriptor.dup(descriptor(destination))) {
                bytes = download(fd.getFd(), plan.url.toExternalForm(), headers(worker, plan.url),
                        plan.checkpoint.getAbsolutePath(), plan.parts,
                        (done, total) -> update(worker, done, total));
            }
            worker.ۦۖۥ();
            if (bytes < 0) {
                throw new InterruptedIOException("Rust download stopped");
            }
            completed = true;
            return true;
        } catch (IOException error) {
            worker.ۦۖۥ();
            throw new mh(108, error);
        } finally {
            worker.ۦۗ۟(worker.ۦۖۚ, info);
            if (completed) {
                plan.checkpoint.delete();
            }
        }
    }

    private static FileDescriptor descriptor(cP destination) throws IOException {
        RandomAccessFile regular = destination.ۦۖۨ();
        return regular != null ? regular.getFD() : destination.ۦۖ۫().ۦۖ۠.getFD();
    }

    private static long update(hi worker, long bytes, long total) throws mh {
        int status = worker.ۦۖۙ.get();
        if (status == 107) {
            return -2L;
        }
        if (status == 106 || status == 100 || Thread.currentThread().isInterrupted()) {
            return -1L;
        }
        worker.ۦۖۨ();
        DownloadInfo info = worker.ۦۖۤ;
        ThreadInfo part = worker.ۦۖۚ;
        if (total >= 0 || bytes > 0) {
            if (total >= 0) {
                info.ۦۦۚ(total);
                part.ۦۗۜ(total).ۦۗۨ(total - 1);
            }
            long previous = part.ۦۖۦ();
            if (previous != bytes) {
                part.ۦۗۥ(bytes);
                info.ۦۥۜ(bytes);
                worker.ۦۖۛ.ۦۖۚ(part.ۦۖۧ(), bytes, part.ۦۖۥ(), bytes,
                        info.ۦۘ۠(), Math.max(0, bytes - previous));
            }
        }
        return speedLimitBytes(info);
    }

    private static long speedLimitBytes(DownloadInfo info) {
        int kib = info.ۦۗۚ();
        return kib >= 8 && kib < 10240 ? kib * 1024L : 0L;
    }

    private static String[] headers(hi worker, URL url) {
        DownloadInfo info = worker.ۦۖۤ;
        aQ.a request = new aQ.a().ۦۖۡ(url);
        String cookie = info.O();
        if (empty(cookie)) {
            cookie = UZ.ۦ۠ۢ(url.toExternalForm());
        }
        if (!empty(cookie)) {
            request.ۦۖۨ("Cookie", cookie);
        }
        String authorization = info.ۦۗۢ();
        if (!empty(authorization)) {
            request.ۦۖۨ("Authorization", authorization);
        }
        String agent = worker.ۦۖۧ;
        if (empty(agent) && !UZ.ۦ۬ۙۗ(info.ۦۛۢ())) {
            agent = UZ.ۦۡ۫(worker.ۦۖۘ());
        }
        UZ.ۥۙۙ(url, request, agent);
        request.ۦۖۨ("Accept", "*/*");
        if (info.ۦۛۗ() != 13) {
            // This getter falls back to the original Referer saved by browser captures.
            String referer = info.ۦۙۖ();
            if (empty(referer)) {
                referer = url.toExternalForm();
            }
            request.ۦۖۨ("Referer", referer);
            request.ۦۖۨ("Origin", UZ.ۦۧۢ(referer));
        }
        if (info.ۦۚۤ() == 1) {
            request.ۦۖۨ("fs", "1");
        }
        Map<String, String> custom = info.ۦۖۗ();
        if (custom != null) {
            request.ۦۖ۬.putAll(custom);
        }
        if ("null".equalsIgnoreCase(agent)) {
            request.ۦۖ۬.remove("User-agent");
        }
        request.ۦۖۨ("Cache-Control", "no-cache, no-store, must-revalidate");
        request.ۦۖۨ("Pragma", "no-cache");
        ArrayList<String> flat = new ArrayList<>();
        for (Map.Entry<String, String> header : request.ۦۖ۬.entrySet()) {
            String name = header.getKey();
            if (!"Connect_Timeout".equalsIgnoreCase(name) && !"Read_Timeout".equalsIgnoreCase(name)
                    && header.getValue() != null) {
                flat.add(name);
                flat.add(header.getValue());
            }
        }
        return flat.toArray(new String[0]);
    }

    private static boolean empty(String value) {
        return value == null || value.isEmpty();
    }

    private static native void configureTrust(byte[][] roots) throws IOException;

    private static native long download(int fd, String url, String[] headers, String checkpoint,
            int parts, Progress progress) throws IOException;
}

