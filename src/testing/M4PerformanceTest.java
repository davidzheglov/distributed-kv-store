package testing;

import app_kvECS.ECSClient;
import app_kvServer.KVServer;
import org.apache.log4j.Level;
import client.KVStore;
import logger.LogSetup;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public class M4PerformanceTest {
    private static final String SERVER_ADDRESS = "localhost";
    private static final int SERVER_PORT = 50000;

    private static final String ENRON_DATASET_PATH = "src/testing/EnronMailDataset";

    private static ECSClient ECSService;
    private static KVServer[] KVServers;

    private KVStore kvClient;

    @BeforeClass
    public static void initialization() throws Exception {
        ECSService = new ECSClient(8085);
        new LogSetup("logs/testing/ECSKVServerTest.log", Level.OFF);
        Thread.sleep(1000);
    }

    @AfterClass
    public static void destruction() throws Exception {
//        if (KVServers != null) {
//            for (KVServer kvServer : KVServers) {
//                kvServer.kill();
//            }
//        }
        ECSService.close();
    }

    @Test
    public void runAllTestCombinations() throws Exception {
        // Test configurations
        int[] threadCounts = {1, 3, 5};
        int[] serverCounts = {1, 3, 5};
        int[] vnodeCounts = {1, 2, 3};

        // Fixed parameters
        final int TOTAL_OPERATIONS = 50;
        final double PUT_RATIO = 0.5;
        final int EMAILS_TO_LOAD = 50;
        final int CACHE_SIZE = 10;
        final String STRATEGY = "FIFO";

        System.out.println("Starting automated performance tests...");
        System.out.println("=====================================");

        for (int vnodeCount: vnodeCounts) {
            for (int serverCount : serverCounts) {
                for (int threadCount : threadCounts) {
                    KVServers = openServers(serverCount, CACHE_SIZE, STRATEGY, vnodeCount);

                    System.out.printf("\nRunning test with %d servers with %d vnodes and %d threads\n",
                            serverCount, vnodeCount, threadCount);
                    System.out.println("-------------------------------------");

                    testMixedConcurrentThroughput(
                            TOTAL_OPERATIONS,
                            threadCount,
                            PUT_RATIO,
                            EMAILS_TO_LOAD
                    );

                    if (KVServers != null) {
                        for (KVServer kvServer : KVServers) {
                            kvServer.clearCache();
                            kvServer.clearStorage();
                            Thread.sleep(1000);
                            kvServer.close();
                        }
                    }
                }
            }
        }
    }

    private void testMixedConcurrentThroughput(
            final int TOTAL_OPERATIONS,
            final int THREAD_COUNT,
            final double PUT_RATIO,
            final int EMAILS_TO_LOAD) throws Exception {

        // Load email dataset
        final Map<String, String> emailData = loadEnronEmails(ENRON_DATASET_PATH, EMAILS_TO_LOAD);
        final int opsPerThread = TOTAL_OPERATIONS / THREAD_COUNT;

        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        final CountDownLatch latch = new CountDownLatch(THREAD_COUNT);

        // Separate timers and counters
        final AtomicLong totalPutTimeNanos = new AtomicLong(0);
        final AtomicLong totalGetTimeNanos = new AtomicLong(0);
        final AtomicInteger putCount = new AtomicInteger(0);
        final AtomicInteger getCount = new AtomicInteger(0);

        // Shared keys for GET operations
        final ConcurrentHashMap<String, String> sharedKeys = new ConcurrentHashMap<>();

        // Create and submit worker threads
        for (int i = 0; i < THREAD_COUNT; i++) {
            executor.submit(() -> {
                try {
                    KVStore threadClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
                    threadClient.connect();

                    Random random = new Random();
                    List<Map.Entry<String, String>> localEntries = new ArrayList<>(emailData.entrySet());
                    Collections.shuffle(localEntries);

                    for (int j = 0; j < opsPerThread; j++) {
                        if (random.nextDouble() < PUT_RATIO || sharedKeys.isEmpty()) {
                            // PUT operation with timing
                            long startPut = System.nanoTime();
                            Map.Entry<String, String> entry = localEntries.get(j % localEntries.size());
                            threadClient.put(entry.getKey(), entry.getValue());
                            sharedKeys.put(entry.getKey(), entry.getValue());
                            totalPutTimeNanos.addAndGet(System.nanoTime() - startPut);
                            putCount.incrementAndGet();
                        } else {
                            // GET operation with timing
                            long startGet = System.nanoTime();
                            String randomKey = sharedKeys.keys().nextElement();
                            threadClient.get(randomKey);
                            totalGetTimeNanos.addAndGet(System.nanoTime() - startGet);
                            getCount.incrementAndGet();
                        }
                    }

                    threadClient.disconnect();
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        executor.shutdown();

        // Calculate throughput metrics
        double totalPutTimeSec = totalPutTimeNanos.get() / 1_000_000_000.0;
        double totalGetTimeSec = totalGetTimeNanos.get() / 1_000_000_000.0;

        double putThroughput = putCount.get() / totalPutTimeSec;
        double getThroughput = getCount.get() / totalGetTimeSec;
        double totalThroughput = (putCount.get() + getCount.get()) /
                ((totalPutTimeNanos.get() + totalGetTimeNanos.get()) / 1_000_000_000.0);

        System.out.println("=== Throughput Results ===");
        System.out.printf("PUT Throughput:  %.2f ops/sec (from %d operations)\n",
                putThroughput, putCount.get());
        System.out.printf("GET Throughput:  %.2f ops/sec (from %d operations)\n",
                getThroughput, getCount.get());
        System.out.printf("Combined Effective Throughput: %.2f ops/sec\n", totalThroughput);
    }

    private Map<String, String> loadEnronEmails(String datasetPath, int maxEmails) throws IOException {
        Map<String, String> emailData = new HashMap<>();
        File datasetDir = new File(datasetPath);

        if (!datasetDir.exists() || !datasetDir.isDirectory()) {
            throw new IOException("Invalid dataset directory: " + datasetPath);
        }

        try (Stream<Path> paths = Files.walk(datasetDir.toPath())) {
            paths.filter(Files::isRegularFile)
                    .limit(maxEmails)
                    .forEach(path -> {
                        try (BufferedReader reader = Files.newBufferedReader(path)) {
                            String firstLine = reader.readLine();
                            String value = extractContentInBrackets(firstLine);
                            if (firstLine != null && value != null) {
                                String key = path.getFileName().toString();
                                emailData.put(key, value);
                            }
                        } catch (IOException e) {
                            System.err.println("Error reading file: " + path + " - " + e.getMessage());
                        }
                    });
        }
        return emailData;
    }

    private String extractContentInBrackets(String line) {
        if (line == null) return null;
        Pattern pattern = Pattern.compile("<([^>]+)>");
        Matcher matcher = pattern.matcher(line);
        if (matcher.find()) {
            return matcher.group(1);
        }
        return null;
    }

    private static KVServer[] openServers(int n, int cacheSize, String strategy, int numVnodes) throws InterruptedException {
        KVServer[] kvServers = new KVServer[n];
        for (int i = 0; i < n; i++) {
            kvServers[i] = new KVServer(SERVER_PORT + i, cacheSize, strategy, numVnodes);
            Thread.sleep(1000);
        }
        return kvServers;
    }
}
