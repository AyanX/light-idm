import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import idm.internet.download.manager.engine.NativeDownload;
import java.io.FileDescriptor;
import java.io.IOException;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public final class NativeDownloadCheck {
    private static final int MIB = 1024 * 1024;
    private static final int SEGMENT = 4 * MIB;
    private static final String ETAG = "\"fixture-v1\"";

    private static final class Asset {
        final byte[] data;
        final boolean ranges;
        final int rate;
        final String rangeUnit;
        final String etag;
        final String weakLastModified;
        final Set<Integer> sockets = ConcurrentHashMap.newKeySet();
        final Set<Integer> starts = ConcurrentHashMap.newKeySet();
        final AtomicInteger requests = new AtomicInteger();
        final AtomicInteger fullResponses = new AtomicInteger();
        final AtomicInteger conditionalRequests = new AtomicInteger();

        Asset(int size, boolean ranges, int rate, int seed) {
            this(size, ranges, rate, seed, "bytes", ETAG, null);
        }

        Asset(int size, boolean ranges, int rate, int seed, String rangeUnit, String etag,
                String weakLastModified) {
            data = new byte[size];
            new java.util.Random(seed).nextBytes(data);
            this.ranges = ranges;
            this.rate = rate;
            this.rangeUnit = rangeUnit;
            this.etag = etag;
            this.weakLastModified = weakLastModified;
        }

        void serve(HttpExchange request) throws IOException {
            serve(request, etag);
        }

        void serve(HttpExchange request, String conditionalEtag) throws IOException {
            try (HttpExchange exchange = request) {
                requests.incrementAndGet();
                String range = exchange.getRequestHeaders().getFirst("Range");
                boolean conditional = exchange.getRequestHeaders().containsKey("If-Range");
                if (conditional) {
                    conditionalRequests.incrementAndGet();
                }
                int start = 0;
                int end = data.length;
                int status = 200;
                // If-Range fails when the timestamp is only a weak validator.
                if (ranges && range != null && (!conditional || weakLastModified == null)) {
                    String[] interval = range.substring("bytes=".length()).split("-");
                    start = Integer.parseInt(interval[0]);
                    end = Integer.parseInt(interval[1]) + 1;
                    status = 206;
                    exchange.getResponseHeaders().set("Content-Range",
                            rangeUnit + " " + start + "-" + (end - 1) + "/" + data.length);
                }
                if (end - start > 1) {
                    starts.add(start);
                    sockets.add(exchange.getRemoteAddress().getPort());
                }
                if (status == 200) {
                    fullResponses.incrementAndGet();
                }
                String responseEtag = conditional ? conditionalEtag : etag;
                if (responseEtag != null) {
                    exchange.getResponseHeaders().set("ETag", responseEtag);
                }
                if (weakLastModified != null) {
                    exchange.getResponseHeaders().set("Last-Modified", weakLastModified);
                }
                exchange.sendResponseHeaders(status, end - start);
                try (OutputStream output = exchange.getResponseBody()) {
                    long started = System.nanoTime();
                    for (int at = start; at < end;) {
                        int count = Math.min(end - at, 32 * 1024);
                        if (rate > 0) {
                            long due = started + (at + count - start) * 1_000_000_000L / rate;
                            while (due > System.nanoTime()) {
                                LockSupport.parkNanos(due - System.nanoTime());
                            }
                        }
                        output.write(data, at, count);
                        at += count;
                    }
                }
            } catch (IOException disconnected) {
                // Pause and cancel close active responses.
            }
        }
    }

    private final Method download;
    private final Field descriptor;
    private final Path directory;
    private final String origin;

    private NativeDownloadCheck(Path directory, String origin) throws ReflectiveOperationException {
        this.directory = directory;
        this.origin = origin;
        Method initialize = NativeDownload.class.getDeclaredMethod("initialize");
        initialize.setAccessible(true);
        initialize.invoke(null);
        download = NativeDownload.class.getDeclaredMethod("download", int.class, String.class,
                String[].class, String.class, int.class, NativeDownload.Progress.class);
        download.setAccessible(true);
        descriptor = FileDescriptor.class.getDeclaredField("fd");
        descriptor.setAccessible(true);
    }

    private Path state(String name) {
        return directory.resolve(name + ".state");
    }

    private Path destination(String name) {
        return directory.resolve(name + ".bin");
    }

    private long transfer(String name, int parts, NativeDownload.Progress progress) throws Exception {
        try (RandomAccessFile file = new RandomAccessFile(destination(name).toFile(), "rw")) {
            try {
                return (long) download.invoke(null, descriptor.getInt(file.getFD()), origin + "/" + name,
                        new String[0], state(name).toString(), parts, progress);
            } catch (InvocationTargetException error) {
                throw new AssertionError("Native download failed", error.getCause());
            }
        }
    }

    private void checkBytes(String name, Asset asset, long bytes) throws IOException {
        assertTrue(bytes == asset.data.length, "incorrect reported file length");
        assertTrue(Arrays.equals(asset.data, Files.readAllBytes(destination(name))),
                "destination bytes do not match");
    }

    private static void assertTrue(boolean expectation, String message) {
        if (!expectation) {
            throw new AssertionError(message);
        }
    }

    public static void main(String[] args) throws Exception {
        Asset fast = new Asset(48 * MIB, true, 1_100_000, 3);
        Asset resume = new Asset(16 * MIB, true, 1_100_000, 5);
        Asset capped = new Asset(8 * MIB, true, 0, 7);
        Asset noRange = new Asset(2 * MIB, false, 0, 11);
        Asset cancel = new Asset(8 * MIB, true, 1_100_000, 13);
        Asset omittedValidator = new Asset(8 * MIB, true, 0, 17);
        Asset conflictingValidator = new Asset(8 * MIB, true, 0, 19);
        String weakDate = "Wed, 21 Oct 2015 07:28:00 GMT";
        Asset weakTag = new Asset(8 * MIB, true, 0, 23, "bytes", "W/" + ETAG, weakDate);
        Asset weakDateOnly = new Asset(8 * MIB, true, 0, 29, "bytes", null, weakDate);
        Asset mixedCaseRange = new Asset(8 * MIB, true, 0, 31, "Bytes", ETAG, null);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService executor = Executors.newCachedThreadPool();
        server.setExecutor(executor);
        server.createContext("/fast", request -> fast.serve(request, null));
        server.createContext("/resume", resume::serve);
        server.createContext("/capped", capped::serve);
        server.createContext("/noRange", noRange::serve);
        server.createContext("/cancel", cancel::serve);
        server.createContext("/omittedValidator", request -> omittedValidator.serve(request, null));
        server.createContext("/conflictingValidator", request ->
                conflictingValidator.serve(request, "\"fixture-v2\""));
        server.createContext("/weakTag", weakTag::serve);
        server.createContext("/weakDateOnly", weakDateOnly::serve);
        server.createContext("/mixedCaseRange", mixedCaseRange::serve);
        Path directory = Files.createTempDirectory("native-download-check-");
        try {
            server.start();
            String origin = "http://127.0.0.1:" + server.getAddress().getPort();
            NativeDownloadCheck tests = new NativeDownloadCheck(directory, origin);
            tests.checkBytes("weakTag", weakTag, tests.transfer("weakTag", 4, (done, total) -> 0));
            tests.checkBytes("weakDateOnly", weakDateOnly,
                    tests.transfer("weakDateOnly", 4, (done, total) -> 0));
            for (Asset weakValidator : new Asset[] {weakTag, weakDateOnly}) {
                assertTrue(weakValidator.conditionalRequests.get() == 0,
                        "a weak timestamp was sent as If-Range");
                assertTrue(weakValidator.fullResponses.get() == 0 && weakValidator.starts.contains(SEGMENT),
                        "a weak validator prevented parallel ranges");
            }
            System.out.println("Weak ETags and unchecked dates keep fresh requests ranged");
            tests.checkBytes("mixedCaseRange", mixedCaseRange,
                    tests.transfer("mixedCaseRange", 4, (done, total) -> 0));
            assertTrue(mixedCaseRange.fullResponses.get() == 0 && mixedCaseRange.starts.contains(SEGMENT),
                    "a mixed-case Content-Range unit prevented parallel ranges");
            System.out.println("Mixed-case Content-Range units keep requests ranged");
            tests.checkBytes("omittedValidator", omittedValidator,
                    tests.transfer("omittedValidator", 4, (done, total) -> 0));
            assertTrue(omittedValidator.fullResponses.get() == 0,
                    "a compliant conditional 206 without ETag fell back to one stream");
            tests.checkBytes("conflictingValidator", conflictingValidator,
                    tests.transfer("conflictingValidator", 4, (done, total) -> 0));
            assertTrue(conflictingValidator.fullResponses.get() == 1,
                    "a conditional 206 with a changed validator did not restart safely");
            System.out.println("Conditional byte ranges accept omitted validators and reject conflicts");
            long start = System.nanoTime();
            tests.checkBytes("fast", fast, tests.transfer("fast", 12, (done, total) -> 0));
            double seconds = (System.nanoTime() - start) / 1e9;
            assertTrue(fast.sockets.size() >= 10, "ranges did not get dedicated sockets");
            System.out.printf(Locale.ROOT, "48 MiB across %d sockets at %.2f MB/s%n",
                    fast.sockets.size(), fast.data.length / 1e6 / seconds);

            long stopped = tests.transfer("resume", 4, (done, total) -> done >= 2 * MIB ? -1 : 0);
            assertTrue(stopped == -1 && Files.isRegularFile(tests.state("resume")), "pause lost checkpoint");
            resume.starts.clear();
            tests.checkBytes("resume", resume, tests.transfer("resume", 0, (done, total) -> 0));
            assertTrue(resume.starts.stream().anyMatch(offset -> offset % SEGMENT != 0),
                    "resume restarted every range");
            System.out.println("Pause and resume preserved partial ranges and matched source bytes");

            start = System.nanoTime();
            tests.checkBytes("capped", capped, tests.transfer("capped", 4, (done, total) -> 2 * MIB));
            seconds = (System.nanoTime() - start) / 1e9;
            assertTrue(seconds >= 3.85, "aggregate Rust limit was exceeded");
            System.out.printf(Locale.ROOT, "2 MiB/s aggregate cap took %.2f s for 8 MiB%n", seconds);

            tests.checkBytes("noRange", noRange, tests.transfer("noRange", 8, (done, total) -> 0));
            assertTrue(noRange.requests.get() == 1, "full response was requested twice");
            System.out.println("Sequential fallback saved the server's unsegmented response");

            stopped = tests.transfer("cancel", 2, (done, total) -> done >= 256 * 1024 ? -2 : 0);
            assertTrue(stopped == -1 && !Files.exists(tests.state("cancel")), "cancel retained checkpoint");
            System.out.println("Cancellation removed the Rust checkpoint");
        } finally {
            server.stop(0);
            executor.shutdownNow();
            try (var files = Files.newDirectoryStream(directory)) {
                for (Path file : files) {
                    Files.deleteIfExists(file);
                }
            }
            Files.delete(directory);
        }
    }
}

