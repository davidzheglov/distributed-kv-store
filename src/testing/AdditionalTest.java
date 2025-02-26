package testing;

import app_kvServer.KVServer;
import client.KVStore;
import org.junit.Test;

import junit.framework.TestCase;

import java.io.IOException;

public class AdditionalTest extends TestCase {

//    private KVStore kvClient;
//    private static KVServer kvServer;
//    static {
//        kvServer = new KVServer(8080, 10, "FIFO");
//    }
//    public void setUp() {
//        kvClient = new KVStore("localhost", 50000);
//        try {
//            kvClient.connect();
//        } catch (Exception e) {
//        }
//    }
//
//    public void tearDown() {
//        kvClient.disconnect();
//    }
//
//    @AfterClass
//    public static void tearDownAfterClass() {
//        kvServer.close();
//    }

    @Test
    public void testCache() {

    }

    @Test
    public void testCacheStrategyFIFO() {

    }

    @Test
    public void testCacheStrategyLRU() {

    }

    @Test
    public void testCacheStrategyLFU() {

    }

    @Test
    public void testMultClient() {

    }

    @Test
    public void testPerformance() throws IOException, InterruptedException {
        int request = 6000;
        String[] strategy = {"FIFO", "LRU", "LFU"};
        int[] putRatio = {80, 50, 20};
        int[] getRatio = {20, 50, 80};
        int[] cacheSizes = {5, 10, 15};
        String key = "foo";
        String value = "bar";
        for (int i = 0; i < 3; i++) {
            for (int j = 0; j < 3; j++) {
                for (int k = 0; k < 3; k++) {
                    System.out.println("--------------------------ROUND START-------------------------");
                    System.out.println("strategy: "+strategy[i]+", get"+getRatio[j]+"%/put"+putRatio[j]+"%, CacheSize: "+cacheSizes[k]);
                    KVServer kvServer = new KVServer(8080, cacheSizes[k], strategy[i]);
                    Thread.sleep(1000); //give some time for kvServer to fully establish
                    KVStore kvClient = new KVStore("localhost", 8080);
                    kvClient.connect();
                    int putRequest = request*putRatio[j]/100;
                    int getRequest = request*getRatio[j]/100;
                    long totalPutTime = 0;
                    long totalGetTime = 0;
                    long start = System.nanoTime();
                    for (int l = 0; l < putRequest; l++) {
                        long putStart = System.nanoTime();
                        kvClient.put(key, value);
                        long putEnd = System.nanoTime();
                        totalPutTime += putEnd - putStart;
                    }
                    for (int l = 0; l < getRequest; l++) {
                        long getStart = System.nanoTime();
                        kvClient.get(key);
                        long getEnd = System.nanoTime();
                        totalGetTime += getEnd - getStart;
                    }
                    long end = System.nanoTime();
                    kvClient.disconnect();
                    kvServer.clearStorage();
                    kvServer.close();
                    double durationInSeconds = (end - start) / 1_000_000_000.0;
                    double putInMillisecond = totalPutTime / 1_000_000.0;
                    double getInMillisecond = totalGetTime / 1_000_000.0;
                    double avgPutLatency = putInMillisecond / putRequest;
                    double avgGetLatency = getInMillisecond / getRequest;
                    double avgLatency = durationInSeconds / request;
                    double throughput = request / durationInSeconds;
                    System.out.println("The average latency of put request is: " + avgPutLatency + "ms");
                    System.out.println("The average latency of get request is: " + avgGetLatency + "ms");
                    System.out.println("The average latency of request is: " + avgLatency + "ms");
                    System.out.println("The throughput of request is: " + throughput +" request/s");
                }
            }
        }
    }

}
