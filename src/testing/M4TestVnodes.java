package testing;

import app_kvECS.ECSClient;
import app_kvServer.KVServer;
import client.KVStore;
import logger.LogSetup;
import org.apache.log4j.Level;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import shared.messages.KVMessage;

import java.io.IOException;
import java.util.ArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class M4TestVnodes {
    private static final String SERVER_ADDRESS = "localhost";
    private static final int SERVER_PORT = 50000;

    private static ECSClient ECSService;
    private static ArrayList<KVServer> kvServers = new ArrayList<>();

    private KVStore kvClient;

    @BeforeClass
    public static void initialization() throws Exception {
        ECSService = new ECSClient(8085);
        new LogSetup("logs/testing/ECSKVServerTest.log", Level.ALL);
        Thread.sleep(1000);
    }

    @AfterClass
    public static void destruction() throws Exception {
        ECSService.close();
    }

    @Test
    public void testSetupVnodes() throws InterruptedException {
        KVServer server1 = new KVServer(50000, 10, "FIFO", 1);
        Thread.sleep(1000);
        KVServer server2 = new KVServer(50001, 10, "FIFO", 2);
        Thread.sleep(1000);
        KVServer server3 = new KVServer(50002, 10, "FIFO", 3);
        Thread.sleep(1000);
        assertTrue(server1.getVnodes().size() == 1);
        assertTrue(server2.getVnodes().size() == 2);
        assertTrue(server3.getVnodes().size() == 3);
        assertTrue(ECSService.getNodes().size() == 6);
        server1.close();
        Thread.sleep(1000);
        server2.close();
        Thread.sleep(1000);
        server3.close();
        Thread.sleep(1000);
    }

    @Test
    public void testMetadataWithVnodes() throws InterruptedException, IOException {
        openServersWithVnodes(new int[] {50000, 50001, 50002}, 10, "FIFO", 3);
        KVStore kvClient = new KVStore("localhost", 50000);
        kvClient.connect();
        Thread.sleep(1000);
        assert(kvClient.requestKeyRange().getStatus() == KVMessage.StatusType.KEYRANGE_SUCCESS);
        assert(kvClient.requestKeyRangeRead().getStatus() == KVMessage.StatusType.KEYRANGE_SUCCESS);
        deSetupServers();
    }

    @Test
    public void testPutGetUpdateWithVnodes() throws InterruptedException, IOException {
        openServersWithVnodes(new int[] {50000, 50001, 50002}, 10, "FIFO", 3);
        clearDB();
        KVStore kvClient = new KVStore("localhost", 50001);
        kvClient.connect();
        Thread.sleep(1000);
        assert(kvClient.put("foo", "bar").getStatus() == KVMessage.StatusType.PUT_SUCCESS);
        Thread.sleep(1000);
        kvClient.disconnect();
        kvClient = new KVStore("localhost", 50002);
        kvClient.connect();
        Thread.sleep(1000);
        assert(kvClient.get("foo").getStatus() == KVMessage.StatusType.GET_SUCCESS);
        Thread.sleep(1000);
        assert(kvClient.put("foo", "bar2").getStatus() == KVMessage.StatusType.PUT_UPDATE);
        Thread.sleep(1000);
        assert(kvClient.put("foo", "null").getStatus() == KVMessage.StatusType.DELETE_SUCCESS);
        Thread.sleep(1000);
        kvClient.disconnect();
        kvClient = new KVStore("localhost", 50001);
        kvClient.connect();
        Thread.sleep(1000);
        assert(kvClient.get("foo").getStatus() == KVMessage.StatusType.GET_ERROR);
    }

    @Test
    public void testSubscriptionWithVnodes() throws IOException, InterruptedException {
        openServersWithVnodes(new int[] {50000, 50001, 50002, 50003, 50004}, 10, "FIFO", 3);
        clearDB();
        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        KVStore kvClient2 = new KVStore(SERVER_ADDRESS, SERVER_PORT);

        kvClient.connect();
        kvClient2.connect();

        String key = "testKey";
        String value = "testValue";
        kvClient.put(key, value);
        Thread.sleep(1000);
        kvClient.subscribeToKeyChanges(key);
        Thread.sleep(1000);
        String value2 = "valueChange";
        kvClient2.put(key, value2);
        Thread.sleep(1000);

        KVMessage notification = kvClient.getTestNotificationStub();
        assertEquals(key, notification.getKey());
        assertEquals(value2, notification.getValue());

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

    private static void openServersWithVnodes(int[] ports, int cacheSize, String strategy, int VnodeNum) throws InterruptedException {
        for (int port: ports) {
            kvServers.add(new KVServer(port, cacheSize, strategy, VnodeNum));
            Thread.sleep(1000);
        }
    }
}
