package testing;

import app_kvECS.ECSClient;
import app_kvServer.KVServer;
import client.KVStore;
import logger.LogSetup;
import org.apache.log4j.Level;
import org.junit.*;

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

public class M3PerformanceTest {
    private static final String SERVER_ADDRESS = "localhost";
    private static final int SERVER_PORT = 50000;
    private static final String ENRON_DATASET_PATH = "src/testing/EnronMailDataset";

    private static ECSClient ECSService;
    private static KVServer[] KVServers;

    private KVStore kvClient;
    private List<String> testKeys = new ArrayList<>();

    @BeforeClass
    public static void initialization() throws Exception {
        ECSService = new ECSClient(8080);
        new LogSetup("logs/testing/ECSKVServerTest.log", Level.OFF);
        Thread.sleep(1000);
        // ===== CONFIGURABLE PARAMETERS =====
        final int SERVER_COUNT = 5;         // Number of servers
        final int CACHE_SIZE = 10;          // Cache size of each server
        final String STRATEGY ="FIFO";      // Strategy of each server

        KVServers = openServers(SERVER_COUNT, CACHE_SIZE, STRATEGY);
    }

    @AfterClass
    public static void destruction() throws Exception {
        for (KVServer kvServer : KVServers) {
            kvServer.kill();
        }
        ECSService.close();
    }

    @Before
    public void setUp() throws Exception {
        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();
    }

    @After
    public void tearDown() throws Exception {
        kvClient.disconnect();
    }

//    @Test
//    public void testBulkPutThroughput() throws IOException {
//        // Load Enron emails and prepare key-value pairs
//
//        Map<String, String> emailData = loadEnronEmails(ENRON_DATASET_PATH, 1000); // Load first n emails
//
//        long startTime = System.currentTimeMillis();
//
//        // Perform PUT operations
//        for (Map.Entry<String, String> entry : emailData.entrySet()) {
//            KVMessage response = kvClient.put(entry.getKey(), entry.getValue());
//            testKeys.add(entry.getKey()); // Store keys for later GET tests
//        }
//
//        long endTime = System.currentTimeMillis();
//        long totalTime = endTime - startTime;
//        double throughput = (emailData.size() / (totalTime / 1000.0)); // ops/sec
//
//        System.out.printf("PUT Throughput: %.2f operations per second%n", throughput);
//    }
//
//    @Test
//    public void testBulkGetThroughput() throws IOException {
//        if (testKeys.isEmpty()) {
//            testBulkPutThroughput(); // Ensure we have data to GET
//        }
//
//        long startTime = System.currentTimeMillis();
//
//        // Perform GET operations
//        for (String key : testKeys) {
//            KVMessage response = kvClient.get(key);
//            assertEquals(KVMessage.StatusType.GET_SUCCESS, response.getStatus());
//            assertNotNull(response.getValue());
//        }
//
//        long endTime = System.currentTimeMillis();
//        long totalTime = endTime - startTime;
//        double throughput = (testKeys.size() / (totalTime / 1000.0)); // ops/sec
//
//        System.out.printf("GET Throughput: %.2f operations per second%n", throughput);
//    }

//    @Test
//    public void testMixedWorkloadThroughput() throws IOException {
//        Map<String, String> emailData = loadEnronEmails(ENRON_DATASET_PATH, 2000);
//        List<String> mixedKeys = new ArrayList<>(emailData.keySet());
//        Collections.shuffle(mixedKeys);
//
//        long startTime = System.currentTimeMillis();
//        int opsCount = 0;
//
//        // 70% GET, 30% PUT workload
//        for (String key : mixedKeys) {
//            if (Math.random() < 0.7) {
//                // GET operation
//                KVMessage response = kvClient.get(key);
//                if (response.getStatus() == KVMessage.StatusType.GET_SUCCESS) {
//                    assertNotNull(response.getValue());
//                }
//            } else {
//                // PUT operation
//                String value = emailData.get(key);
//                KVMessage response = kvClient.put(key, value);
//                assertEquals(KVMessage.StatusType.PUT_SUCCESS, response.getStatus());
//            }
//            opsCount++;
//        }
//
//        long endTime = System.currentTimeMillis();
//        double throughput = (opsCount / ((endTime - startTime) / 1000.0));
//
//        System.out.printf("Mixed Workload Throughput: %.2f operations per second%n", throughput);
//    }
//
@Test
public void testMixedConcurrentThroughput() throws Exception {
    // ===== CONFIGURABLE PARAMETERS =====
    final int TOTAL_OPERATIONS = 500;
    final int THREAD_COUNT = 5;
    final double PUT_RATIO = 0.5;
    final int EMAILS_TO_LOAD = 500;
    // ===================================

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

    System.out.println("\n=== Throughput Results ===");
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

        // Use Files.walk to recursively go through all directories
        try (Stream<Path> paths = Files.walk(datasetDir.toPath())) {
            paths.filter(Files::isRegularFile)
//                    .filter(path -> path.toString().endsWith(".txt")) // or other email extensions
                    .limit(maxEmails)
                    .forEach(path -> {
                        try (BufferedReader reader = Files.newBufferedReader(path)) {
                            String firstLine = reader.readLine(); // Only read first line
                            String value = extractContentInBrackets(firstLine);
                            if (firstLine != null) {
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
        Pattern pattern = Pattern.compile("<([^>]+)>");
        Matcher matcher = pattern.matcher(line);
        if (matcher.find()) {
            return matcher.group(1); // Return first match within <>
        }
        return null; // Return null if no <> content found
    }

    private static KVServer[] openServers(int n, int cacheSize, String strategy) throws InterruptedException {
        KVServer[] kvServers = new KVServer[n];
        for (int i = 0; i < n; i++) {
            kvServers[i] = new KVServer(SERVER_PORT+i, cacheSize, strategy);
            Thread.sleep(1000);
        }
        return kvServers;
    }
}