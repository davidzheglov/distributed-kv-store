package testing;

import app_kvECS.ECSClient;
import app_kvServer.KVServer;
import client.KVStore;
import logger.LogSetup;
import org.apache.log4j.Level;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import shared.messages.KVMessage;

import java.io.IOException;
import java.util.*;

import static org.junit.Assert.*;

public class M3Test {
    private static final String SERVER_ADDRESS = "localhost";
    private static final int SERVER_PORT = 50000;

    private static final String ENRON_DATASET_PATH = "src/testing/EnronMailDataset";

    private static ECSClient ECSService;
    private static ArrayList<KVServer> kvServers = new ArrayList<>();

    private KVStore kvClient;

    @BeforeClass
    public static void initialization() throws Exception {
        ECSService = new ECSClient(8080);
        new LogSetup("logs/testing/ECSKVServerTest.log", Level.ALL);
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

//    @Test
//    public void testUpdateCoordinatorReplica1() throws InterruptedException {
//        // 3 servers. Expect to see each pointing others as coordinator1/2 and replica 1/2
//        openServers(new int[] {50000, 50001, 50002}, 10, "FIFO");
//
//        clearDB();
//
//        assertTrue(!kvServers.get(0).getCoordinator1().getCoordinator().isClosed() &&
//                !kvServers.get(0).getCoordinator2().getCoordinator().isClosed()
//        );
//        assertTrue(!kvServers.get(0).getReplicas()[0].getReplica().isClosed() &&
//                !kvServers.get(0).getReplicas()[1].getReplica().isClosed()
//        );
//        assertTrue(!kvServers.get(1).getCoordinator1().getCoordinator().isClosed() &&
//                !kvServers.get(1).getCoordinator2().getCoordinator().isClosed()
//        );
//        assertTrue(!kvServers.get(1).getReplicas()[0].getReplica().isClosed() &&
//                !kvServers.get(1).getReplicas()[1].getReplica().isClosed()
//        );
//        assertTrue(!kvServers.get(2).getCoordinator1().getCoordinator().isClosed() &&
//                !kvServers.get(2).getCoordinator2().getCoordinator().isClosed()
//        );
//        assertTrue(!kvServers.get(2).getReplicas()[0].getReplica().isClosed() &&
//                !kvServers.get(2).getReplicas()[1].getReplica().isClosed()
//        );
//
//        deSetupServers();
//    }
//
//    @Test
//    public void testUpdateCoordinatorReplica2() throws InterruptedException {
//        // Remove until 2 server left. Expect to see they are their coordinator1 and replica1
//        openServers(new int[] {50000, 50001, 50002}, 10, "FIFO");
//
//        clearDB();
//
//        kvServers.get(2).close();
//        Thread.sleep(1000);
//
//        assertTrue(!kvServers.get(0).getCoordinator1().getCoordinator().isClosed() &&
//                kvServers.get(0).getCoordinator2().getCoordinator().isClosed()
//        );
//        assertTrue(!kvServers.get(0).getReplicas()[0].getReplica().isClosed() &&
//                kvServers.get(0).getReplicas()[1].getReplica().isClosed()
//        );
//
//        assertTrue(!kvServers.get(1).getCoordinator1().getCoordinator().isClosed() &&
//                kvServers.get(1).getCoordinator2().getCoordinator().isClosed()
//        );
//        assertTrue(!kvServers.get(1).getReplicas()[0].getReplica().isClosed() &&
//                kvServers.get(1).getReplicas()[1].getReplica().isClosed()
//        );
//        deSetupServers();
//    }
//
//    @Test
//    public void testUpdateCoordinatorReplica3() throws InterruptedException {
//        // Remove until 1 server left. Expect to see no Coordinator and Replicas
//        openServers(new int[] {50000, 50001, 50002}, 10, "FIFO");
//
//        clearDB();
//
//        for (int i = 1; i < 3; i++) {
//            kvServers.get(i).close();
//            Thread.sleep(1000);
//        }
//        assertTrue(kvServers.get(0).getCoordinator1().getCoordinator().isClosed() &&
//                kvServers.get(0).getCoordinator2().getCoordinator().isClosed()
//        );
//        assertTrue(kvServers.get(0).getReplicas()[0].getReplica().isClosed() &&
//                kvServers.get(0).getReplicas()[1].getReplica().isClosed()
//        );
//        deSetupServers();
//    }

    @Test
    public void testReplication_PutAfterServersInit() throws IOException, InterruptedException {
        openServers(new int[] {50000, 50001, 50002, 50003, 50004}, 10, "FIFO");

        clearDB();

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();

        String key = "testKey";
        String value = "testValue";
        kvClient.put(key, value);

        Thread.sleep(1000);

        int countKeyInServers = 0;
        for (KVServer kvServer : kvServers) {
            if (kvServer.inStorage(key)) {
                countKeyInServers++;
            }
        }

        assertEquals(3, countKeyInServers);

        deSetupServers();
    }

    @Test
    public void testReplication_PutBeforeServersInit() throws IOException, InterruptedException {
        openServers(new int[] {50000}, 10, "FIFO");

        clearDB();

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();

        String key = "testKey";
        String value = "testValue";
        kvClient.put(key, value);

        Thread.sleep(1000);

        openServers(new int[] {50001, 50002}, 10, "FIFO");

        Thread.sleep(1000);

        int countKeyInServers = 0;
        for (KVServer kvServer : kvServers) {
            if (kvServer.inStorage(key)) {
                countKeyInServers++;
            }
        }

        assertEquals(3, countKeyInServers);

        deSetupServers();
    }

    @Test
    public void testConsistencyWithNodeFailures() throws Exception {
        openServers(new int[] {50000, 50001, 50002, 50003, 50004}, 10, "FIFO");

        clearDB();

        Thread.sleep(1000);

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();

        String key = "testKey";
        String value = "testValue";
        kvClient.put(key, value);

        Thread.sleep(1000);

        // First four nodes fail, including the one the client is connected to
        for (int i = 0; i < 4; i++) {
            kvServers.get(i).close();
            Thread.sleep(1000);
        }

        String actualValue = kvServers.get(4).getKV(key);

        System.out.println("First assert: " + actualValue);
        assertEquals(value, actualValue);

        // Create four new servers
        openServers(new int[] {50005, 50006, 50007, 50008}, 10, "FIFO");

        Thread.sleep(1000);

        // Kill all servers except the newest one
        for (int i = 4; i < 9; i++) {
            kvServers.get(i).close();
        }

        String actualValue2 = kvServers.get(8).getKV(key);

        assertEquals(value, actualValue2);

        deSetupServers();
    }

    @Test
    public void testKVUpdatePropagation() throws Exception {
        openServers(new int[] {50000}, 10, "FIFO");

        clearDB();

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();

        String key = "testKey";
        String value = "testValue";
        kvClient.put(key, value);

        openServers(new int[] {50001, 50002}, 10, "FIFO");

        String value2 = "testValue2";
        kvClient.put(key, value2);

        Thread.sleep(1000);

        int countServersThatHaveKey = 0;

        for (KVServer kvServer : kvServers) {
            if (kvServer.inStorage(key)) {
                assertEquals(value2, kvServer.getKV(key));
                countServersThatHaveKey++;
            }
        }

        assertEquals(3, countServersThatHaveKey);

        deSetupServers();
    }

    @Test
    public void testKVDeletePropagation() throws InterruptedException, IOException {
        openServers(new int[] {50000, 50001, 50002}, 10, "FIFO");

        clearDB();

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();

        String key = "testKey";
        String value = "testValue";
        kvClient.put(key, value);

        Thread.sleep(1000);

        for (KVServer kvServer: kvServers) {
            assertTrue(kvServer.inStorage(key));
        }

        // Delete key value pair
        kvClient.put(key, "null");

        Thread.sleep(5000);

        for (KVServer kvServer: kvServers) {
            assertFalse(kvServer.inStorage(key));
        }

        deSetupServers();
    }

    @Test
    public void testConsistentKeyrangeRead() throws InterruptedException, IOException {
        openServers(new int[] {50000, 50001, 50002, 50003, 50004}, 10, "FIFO");

        clearDB();

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();

        String metadataThatClientReceived = kvClient.requestKeyRangeRead().getKey();

        String metadataOnServer = kvServers.get(4).getReadMetadataAsString();

        String metadataOnECS = ECSService.getReadMetadata();

        assertEquals(metadataOnServer, metadataThatClientReceived);
        assertEquals(metadataOnECS, metadataThatClientReceived);

        deSetupServers();
    }

    private static void clearDB() {
        for (KVServer kvServer: kvServers) {
            kvServer.clearCache();
            kvServer.clearStorage();
        }
    }

    private static void deSetupServers() {
        clearDB();
        for (KVServer kvServer: kvServers) {
            try {
                Thread.sleep(1000);
                kvServer.close();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
        kvServers = new ArrayList<>();
    }

    private static void openServers(int[] ports, int cacheSize, String strategy) throws InterruptedException {
        for (int port: ports) {
            kvServers.add(new KVServer(port, cacheSize, strategy, 1));
            Thread.sleep(1000);
        }
    }
}