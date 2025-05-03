package testing;

import app_kvClient.KVClient;
import app_kvECS.ECSClient;
import app_kvServer.KVServer;
import client.KVStore;
import logger.LogSetup;
import org.apache.log4j.Level;
import org.junit.Test;

import junit.framework.TestCase;
import shared.messages.KVMessage;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;

public class AdditionalTest extends TestCase {

    static ECSClient EcsClient = null;
    static {
        try {
            EcsClient = new ECSClient(8080);
            new LogSetup("logs/testing/ECSKVServerTest.log", Level.OFF);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testCache() throws Exception {
        KVServer kvServer = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1000);
        KVStore kvClient = new KVStore("localhost", 50000);
        kvClient.connect();
        kvClient.put("foo", "bar");
        kvClient.get("foo");
        assertTrue(kvServer.inCache("foo"));
        kvClient.put("foo", "far");
        assertEquals("far", kvServer.getCache().get("foo"));
        kvClient.put("foo","null");
        assertFalse(kvServer.inCache("foo"));
        kvClient.disconnect();
        kvServer.clearStorage();
        kvServer.close();
    }

    @Test
    public void testCacheStrategyFIFO() throws Exception {
        KVServer kvServer = new KVServer(50000, 3, "FIFO");
        Thread.sleep(1000);
        KVStore kvClient = new KVStore("localhost", 50000);
        kvClient.connect();
        kvClient.put("foo0", "bar0");
        kvClient.get("foo0");
        kvClient.put("foo1", "bar1");
        kvClient.get("foo1");
        kvClient.put("foo2", "bar2");
        kvClient.get("foo2");
        kvClient.put("foo3", "bar3");
        kvClient.get("foo3");
        assertNull(kvServer.getCache().get("foo0"));
        kvClient.disconnect();
        kvServer.clearStorage();
        kvServer.close();
    }

    @Test
    public void testCacheStrategyLRU() throws Exception {
        KVServer kvServer = new KVServer(50000, 3, "LRU");
        Thread.sleep(1000);
        KVStore kvClient = new KVStore("localhost", 50000);
        kvClient.connect();
        kvClient.put("foo0", "bar0");
        kvClient.get("foo0");
        kvClient.put("foo1", "bar1");
        kvClient.get("foo1");
        kvClient.put("foo2", "bar2");
        kvClient.get("foo2");
        kvClient.get("foo0");
        kvClient.put("foo3", "bar3");
        kvClient.get("foo3");
        assertNull(kvServer.getCache().get("foo1"));
        kvClient.disconnect();
        kvServer.clearStorage();
        kvServer.close();
    }

    @Test
    public void testCacheStrategyLFU() throws Exception {
        KVServer kvServer = new KVServer(50000, 3, "LRU");
        Thread.sleep(1000);
        KVStore kvClient = new KVStore("localhost", 50000);
        kvClient.connect();
        kvClient.put("foo0", "bar0");
        kvClient.get("foo0");
        kvClient.put("foo1", "bar1");
        kvClient.get("foo1");
        kvClient.put("foo2", "bar2");
        kvClient.get("foo2");

        kvClient.get("foo0");
        kvClient.get("foo0");
        kvClient.get("foo1");
        kvClient.get("foo1");

        kvClient.put("foo3", "bar3");
        kvClient.get("foo3");
        assertNull(kvServer.getCache().get("foo2"));
        kvClient.disconnect();
        kvServer.clearStorage();
        kvServer.close();
    }

    @Test
    public void testSQLInjection() throws Exception {
        KVServer kvServer = new KVServer(50000, 3, "LRU");
        Thread.sleep(1000);
        KVStore kvClient = new KVStore("localhost", 50000);
        kvClient.connect();
        kvClient.put("Secret", "Data");
        String maliciousKey = "foo' OR '1'='1";
        assertEquals(KVMessage.StatusType.GET_ERROR, kvClient.get(maliciousKey).getStatus());
        kvClient.put(maliciousKey, "modifiedData");
        assertEquals("Data", kvClient.get("Secret").getValue());
        kvClient.disconnect();
        kvServer.clearStorage();
        kvServer.close();
    }
//    @Test
//    public void testPerformance() throws Exception {
//        int request = 6000;
//        String[] strategy = {"FIFO", "LRU", "LFU"};
//        int[] putRatio = {80, 50, 20};
//        int[] getRatio = {20, 50, 80};
//        int[] cacheSizes = {5, 10, 15};
//        String key = "foo";
//        String value = "bar";
//        for (int i = 0; i < 3; i++) {
//            for (int j = 0; j < 3; j++) {
//                for (int k = 0; k < 3; k++) {
//                    System.out.println("--------------------------ROUND START-------------------------");
//                    System.out.println("strategy: "+strategy[i]+", get"+getRatio[j]+"%/put"+putRatio[j]+"%, CacheSize: "+cacheSizes[k]);
//                    KVServer kvServer = new KVServer(50000, cacheSizes[k], strategy[i]);
//                    Thread.sleep(1000);
//                    KVStore kvClient = new KVStore("localhost", 50000);
//                    kvClient.connect();
//                    int putRequest = request*putRatio[j]/100;
//                    int getRequest = request*getRatio[j]/100;
//                    long totalPutTime = 0;
//                    long totalGetTime = 0;
//                    long start = System.nanoTime();
//                    for (int l = 0; l < putRequest/600; l++) {
//                        for (int m = 0; m < 600; m++) {
//                            long putStart = System.nanoTime();
//                            kvClient.put(key+m, value+m);
//                            long putEnd = System.nanoTime();
//                            totalPutTime += putEnd - putStart;
//                        }
//                    }
//                    for (int l = 0; l < getRequest/600; l++) {
//                        for (int m = 0; m < 600; m++) {
//                            long getStart = System.nanoTime();
//                            kvClient.get(key);
//                            long getEnd = System.nanoTime();
//                            totalGetTime += getEnd - getStart;
//                        }
//                    }
//                    long end = System.nanoTime();
//                    kvClient.disconnect();
//                    kvServer.clearStorage();
//                    kvServer.close();
//                    double durationInSeconds = (end - start) / 1_000_000_000.0;
//                    double totalRequestTimeInMillisecond = (totalGetTime + totalPutTime) / 1_000_000.0;
//                    double putInMillisecond = totalPutTime / 1_000_000.0;
//                    double getInMillisecond = totalGetTime / 1_000_000.0;
//                    double avgPutLatency = putInMillisecond / putRequest;
//                    double avgGetLatency = getInMillisecond / getRequest;
//                    double avgLatency = totalRequestTimeInMillisecond / request;
//                    double throughput = request / durationInSeconds;
//                    System.out.println("The average latency of put request is: " + avgPutLatency + "ms");
//                    System.out.println("The average latency of get request is: " + avgGetLatency + "ms");
//                    System.out.println("The average latency of request is: " + avgLatency + "ms");
//                    System.out.println("The throughput of request is: " + throughput +" request/s");
//                }
//            }
//        }
//    }
}
