package testing;

import app_kvECS.ECSClient;
import app_kvServer.KVServer;
import client.KVStore;
import logger.LogSetup;
import org.apache.log4j.Level;
import org.junit.Test;

import junit.framework.TestCase;
import shared.messages.ECSMessage;
import shared.messages.KVMessage;
import shared.messages.KVMessageImpl;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class M2AdditionalTest extends TestCase {
    // Test INIT
    static ECSClient EcsClient;

    static {
        try {
            EcsClient = new ECSClient(8080);
            new LogSetup("logs/testing/ECSKVServerTest.log", Level.ALL);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testInitialize() throws InterruptedException {
        KVServer server = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1000);
        assert (server.getHashValue() != null);
        server.close();
    }

    @Test
    public void testAddRemoveNode1() throws InterruptedException {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1000);
        assert (EcsClient.getNodeByKey(server1.getHashValue()).getBlockingQueue().isEmpty());
        assert (server1.getECS().getResponseQueue().isEmpty());
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(1000);
        assert (EcsClient.getNodeByKey(server1.getHashValue()).getBlockingQueue().isEmpty());
        assert (server1.getECS().getResponseQueue().isEmpty());
        assert (EcsClient.getNodeByKey(server2.getHashValue()).getBlockingQueue().isEmpty());
        assert (server2.getECS().getResponseQueue().isEmpty());
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(1000);
        assert (EcsClient.getNodeByKey(server1.getHashValue()).getBlockingQueue().isEmpty());
        assert (server1.getECS().getResponseQueue().isEmpty());
        assert (EcsClient.getNodeByKey(server2.getHashValue()).getBlockingQueue().isEmpty());
        assert (server2.getECS().getResponseQueue().isEmpty());
        assert (EcsClient.getNodeByKey(server3.getHashValue()).getBlockingQueue().isEmpty());
        assert (server3.getECS().getResponseQueue().isEmpty());
        server1.close();
        server2.close();
        server3.close();
    }

    @Test
    public void testAddRemoveNode2() throws InterruptedException {
        // Three server joins nearly concurrently
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(1);
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(1000);
        assert (EcsClient.getNodeByKey(server1.getHashValue()).getBlockingQueue().isEmpty());
        assert (server1.getECS().getResponseQueue().isEmpty());
        assert (EcsClient.getNodeByKey(server2.getHashValue()).getBlockingQueue().isEmpty());
        assert (server2.getECS().getResponseQueue().isEmpty());
        assert (EcsClient.getNodeByKey(server3.getHashValue()).getBlockingQueue().isEmpty());
        assert (server3.getECS().getResponseQueue().isEmpty());
        server1.close();
        server2.close();
        server3.close();
    }

    @Test
    public void testAddRemoveNode3() throws InterruptedException {
        // Server remove at the same time the new server join
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(1000); // avoid the case where close request is send immediately before fully setup
        server1.close();
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(1);
        server2.close();
        KVServer server4 = new KVServer(50003, 10, "FIFO");
        Thread.sleep(1000);
        server3.close();
        server4.close();
    }

    @Test
    public void testAddRemoveNode4() throws InterruptedException {
        // Servers close down until no server is connecting to ECS, then new Server join
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(1);
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(1000);
        server1.close();
        server2.close();
        server3.close();
        KVServer server4 = new KVServer(50003, 10, "FIFO");
        Thread.sleep(1000);
        assert (EcsClient.getNodeByKey(server4.getHashValue()).getBlockingQueue().isEmpty());
        assert (server4.getECS().getResponseQueue().isEmpty());
        server4.close();
    }

    @Test
    public void testServerStopped() throws Exception {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1000);
        server1.closeServer(); // test function to mimic the situation that the server is initializing
        KVStore client1 = new KVStore("localhost", 50000);
        client1.connect();
        assert (client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_STOPPED);
        client1.disconnect();
        server1.close();
    }

    @Test
    public void testWriteLock() throws Exception {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1000);
        server1.lock(); // mimic the situation when the server is locked
        KVStore client1 = new KVStore("localhost", 50000);
        client1.connect();
        assert (client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_WRITE_LOCK);
        client1.disconnect();
        server1.close();
    }

//    @Test
//    public void testServerNotResponsible() throws Exception {
//        KVServer server1 = new KVServer(50000, 10, "FIFO");
//        Thread.sleep(1000);
//        KVServer server2 = new KVServer(50001, 10, "FIFO");
//        Thread.sleep(1000);
//        if (server1.isInRange("foo")) {
//            KVStore client1 = new KVStore("localhost", 50001);
//            client1.connect();
//            assert (client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_NOT_RESPONSIBLE);
//            Thread.sleep(1000);
//            client1.disconnect();
//            assert (server1.inStorage("foo"));
//            server1.clearStorage();
//        } else if (server2.isInRange("foo")) {
//            KVStore client1 = new KVStore("localhost", 50000);
//            client1.connect();
//            assert (client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_NOT_RESPONSIBLE);
//            Thread.sleep(1000);
//            client1.disconnect();
//            assert (server2.inStorage("foo"));
//            server2.clearStorage();
//        }
//        server1.close();
//        server2.close();
//    }

    @Test
    public void testGetKeyRange() throws Exception {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1000);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(1000);
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(1000);
        KVStore client1 = new KVStore("localhost", 50001);
        client1.connect();
        KVMessageImpl response = (KVMessageImpl) client1.requestKeyRange();
        assert (response.getStatus() == KVMessage.StatusType.KEYRANGE_SUCCESS);
        System.out.println("Client receives response: " + response);
        client1.disconnect();
        server1.close();
        server2.close();
        server3.close();
    }

    @Test
    public void testDataTransfer() throws Exception {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1000);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(1000);
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(1000);
        KVStore client1 = new KVStore("localhost", 50000);
        server1.clearStorage();
        server2.clearStorage();
        server3.clearStorage();
        client1.connect();
        client1.put("foo1", "bar1");
        client1.put("foo2", "bar2");
        client1.put("foo3", "bar3");
        client1.disconnect();
        server1.close();
        server2.close();
        Thread.sleep(1000);
        assert (server3.inStorage("foo1"));
        assert (server3.inStorage("foo2"));
        assert (server3.inStorage("foo3"));
        server3.close();
        // Test whether the kvpairs are "transferred", ie copied and deleted, not in the original server anymore
        server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(100);
        client1 = new KVStore("localhost", 50000);
        client1.connect();
        assert (!server1.inStorage("foo1"));
        assert (!server1.inStorage("foo2"));
        assert (!server1.inStorage("foo3"));
        server1.close();
        // Test whether the kvpairs are persistently stored in the server
        server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(100);
        assert (server3.inStorage("foo1"));
        assert (server3.inStorage("foo2"));
        assert (server3.inStorage("foo3"));
        server3.clearStorage();
        server3.close();
    }

    @Test
    public void testAddRemoveNodeWithDataTransfer() throws InterruptedException, IOException {
        // Three server joins nearly concurrently
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1000);
        server1.clearStorage();
        KVStore client1 = new KVStore("localhost", 50000);
        client1.connect();
        KVMessage response = client1.put("foo", "bar0");
        assert (response.getStatus() == KVMessage.StatusType.PUT_SUCCESS);
        response = client1.get("foo");
        assert(response.getStatus() == KVMessage.StatusType.GET_SUCCESS);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        response = client1.put("foo", "bar1");
        assert (response.getStatus() == KVMessage.StatusType.PUT_UPDATE);
        response = client1.get("foo");
        assert(response.getStatus() == KVMessage.StatusType.GET_SUCCESS);
        Thread.sleep(1000);
//        KVServer server3 = new KVServer(50002, 10, "FIFO");
//        response = client1.put("foo", "bar2"); // UNLOCK too soon without update metadata
//        assert (response.getStatus() == KVMessage.StatusType.PUT_UPDATE);
//        response = client1.get("foo");
//        assert(response.getStatus() == KVMessage.StatusType.GET_SUCCESS);
//        Thread.sleep(1000);
        assert(EcsClient.getNodeByKey(server1.getHashValue()).getBlockingQueue().isEmpty());
        assert(server1.getECS().getResponseQueue().isEmpty());
        assert(EcsClient.getNodeByKey(server2.getHashValue()).getBlockingQueue().isEmpty());
        assert(server2.getECS().getResponseQueue().isEmpty());
//        assert(EcsClient.getNodeByKey(server3.getHashValue()).getBlockingQueue().isEmpty());
//        assert(server3.getECS().getResponseQueue().isEmpty());
        // Server remove at the same time the new server join
        server2.close();
//        KVServer server4 = new KVServer(50001, 10, "FIFO");
//        KVStore client3 = new KVStore("localhost",50001);
//        client3.connect();
//        response = client3.put("foo", "bar4");
//        assert (response.getStatus() == KVMessage.StatusType.PUT_UPDATE);
//        response = client3.get("foo");
//        assert(response.getStatus() == KVMessage.StatusType.GET_SUCCESS);
//        Thread.sleep(1000);
        assert(EcsClient.getNodeByKey(server1.getHashValue()).getBlockingQueue().isEmpty());
        assert(server1.getECS().getResponseQueue().isEmpty());
//        assert(EcsClient.getNodeByKey(server3.getHashValue()).getBlockingQueue().isEmpty());
//        assert(server3.getECS().getResponseQueue().isEmpty());
//        assert(EcsClient.getNodeByKey(server4.getHashValue()).getBlockingQueue().isEmpty());
//        assert(server4.getECS().getResponseQueue().isEmpty());
        // Servers close down until no server is connecting to ECS, then new Server join
        // Data is loss, since there is no data transfer process
//        server3.close();
//        server4.close();
        server1.close();
        Thread.sleep(1000);
        KVServer server5 = new KVServer(50002, 10, "FIFO");
        KVStore client4 = new KVStore("localhost",50002);
        client4.connect();
        response = client4.put("foo", "bar5");
        assert (response.getStatus() == KVMessage.StatusType.PUT_SUCCESS);
        response = client4.get("foo");
        assert(response.getStatus() == KVMessage.StatusType.GET_SUCCESS);
        Thread.sleep(1000);
        assert(EcsClient.getNodeByKey(server5.getHashValue()).getBlockingQueue().isEmpty());
        assert(server5.getECS().getResponseQueue().isEmpty());
        client4.disconnect();
        server5.clearStorage();
        server5.close();
        Thread.sleep(1000);
    }

//    @Test
//    public void testPerformanceUpdated() throws Exception {
//        int portStartFrom = 50000;
//        int request = 270; // Set it to 6000 for 1 server, 120 for 3 or 5 servers
////        int NumOfDifferentKey = 15;
////    String[] strategy = {"FIFO", "LRU", "LFU"};
//        int[] putRatio = {80, 50, 20};
//        int[] getRatio = {20, 50, 80};
////    int[] cacheSizes = {5, 10, 15};
//        int[] numServerUsed = {1, 3, 5};
//        int[] numClientServed = {1, 3, 5};
//        String key = "foo";
//        String value = "bar";
////        for (int i = 0; i < 3; i++) {
//        int i = 0; // manually set as 0, 1, 2 to make the loop smaller, allow test partially
////            for (int j = 0; j < 3; j++) {
//            int j = 2; // manually set as 0, 1, 2 to select # clients to serve
//                for (int k = 0; k < 3; k++) {
//                    System.out.println("--------------------------ROUND START-------------------------");
////                    System.out.println("strategy: "+strategy[i]+", get"+getRatio[j]+"%/put"+putRatio[j]+"%, CacheSize: "+cacheSizes[k]);
//                    System.out.println("# servers used: " + numServerUsed[i] + ", # clients served: " + numClientServed[j] + ", get" + getRatio[k] + "%/put" + putRatio[k] + "%");
//                    List<KVServer> servers = new ArrayList<>();
//                    // Starting the servers
//                    for (int l = 0; l < numServerUsed[i]; l++) {
//                        KVServer kvServer = new KVServer(portStartFrom + l, 10, "FIFO");
//                        servers.add(kvServer);
//                        Thread.sleep(100); // give some time for servers to be fully setup
//                        kvServer.clearStorage();
//                    }
//
//                    int putRequest = request * putRatio[j] / 100;
//                    int getRequest = request * getRatio[j] / 100;
//
//                    final long[] totalPutTime = {0};
//                    final long[] totalGetTime = {0};
//
//                    CountDownLatch latch = new CountDownLatch(numClientServed[j]);
//
//                    for (int l = 0; l < numClientServed[j]; l++) {
//                        int numClient = numClientServed[j];
//                        int diffKeyForClient = 600 / numClient; // test on in total 30 different keys
//                        int offset = l * diffKeyForClient; // each client use different range of keys
//                        new Thread() {
//                            @Override
//                            public void run() {
//                                KVStore client = new KVStore("localhost", 50000);
//                                try {
//                                    client.connect();
//                                } catch (IOException e) {
//                                    throw new RuntimeException(e);
//                                }
//                                int localPutRequest = putRequest / numClient;
//                                int localGetRequest = getRequest / numClient;
//                                for (int m = 0; m < localPutRequest / diffKeyForClient; m++) {
//                                    for (int n = 0; n < diffKeyForClient; n++) {
//                                        long putStart = System.nanoTime();
//                                        try {
//                                            client.put(key + (n + offset), value + (n + offset));
//                                        } catch (IOException e) {
//                                            throw new RuntimeException(e);
//                                        }
//                                        long putEnd = System.nanoTime();
//                                        totalPutTime[0] += putEnd - putStart;
//                                    }
//                                }
//                                for (int m = 0; m < localGetRequest / diffKeyForClient; m++) {
//                                    for (int n = 0; n < diffKeyForClient; n++) {
//                                        long getStart = System.nanoTime();
//                                        try {
//                                            client.get(key + (n + offset));
//                                        } catch (IOException e) {
//                                            throw new RuntimeException(e);
//                                        }
//                                        long getEnd = System.nanoTime();
//                                        totalGetTime[0] += getEnd - getStart;
//                                    }
//                                }
//                                client.disconnect();
//                                latch.countDown();
//                            }
//                        }.start();
//                    }
//
//                    latch.await();
//
//                    servers.forEach((server -> {
//                        server.clearStorage();
//                        server.close();
//                    }));
//
//                    double totalRequestTime= (totalGetTime[0] + totalPutTime[0]) / 1_000_000_000.0;
//                    double totalRequestTimeInMillisecond = (totalGetTime[0] + totalPutTime[0]) / 1_000_000.0;
//                    double putInMillisecond = totalPutTime[0] / 1_000_000.0;
//                    double getInMillisecond = totalGetTime[0] / 1_000_000.0;
//                    double avgPutLatency = putInMillisecond / putRequest;
//                    double avgGetLatency = getInMillisecond / getRequest;
//                    double avgLatency = totalRequestTimeInMillisecond / request;
//                    double throughput = request / totalRequestTime;
//                    System.out.println("The average latency of put request is: " + avgPutLatency + "ms");
//                    System.out.println("The average latency of get request is: " + avgGetLatency + "ms");
//                    System.out.println("The average latency of request is: " + avgLatency + "ms");
//                    System.out.println("The throughput of request is: " + throughput + " request/s");
////            }
//                }
////            }
////        }
//    }
}
