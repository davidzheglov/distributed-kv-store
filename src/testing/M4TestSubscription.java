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

import static org.junit.Assert.*;

// Note that the test can be run with zookeeper setup only
public class M4TestSubscription {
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
    public void testSubscription_Simple() throws IOException, InterruptedException {
        openServers(new int[] {50000, 50001, 50002, 50003, 50004}, 10, "FIFO");

        clearDB();

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        KVStore kvClient2 = new KVStore(SERVER_ADDRESS, SERVER_PORT);

        kvClient.connect();
        kvClient2.connect();

        String key = "testKey";
        String value = "testValue";
        kvClient.put(key, value);

        kvClient.subscribeToKeyChanges(key);

        String value2 = "valueChange";
        kvClient2.put(key, value2);

        Thread.sleep(1000);

        KVMessage notification = kvClient.getTestNotificationStub();
        assertEquals(key, notification.getKey());
        assertEquals(value2, notification.getValue());

        deSetupServers();
    }

    @Test
    public void testSubscription_SubscribeAfterServersInit() throws IOException, InterruptedException {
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

        KVStore kvClient2 = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient2.connect();

        kvClient2.subscribeToKeyChanges(key);

        String value2 = "valueChanged";
        kvClient.put(key, value2);

        Thread.sleep(1000);

        KVMessage notification = kvClient2.getTestNotificationStub();

        assertEquals(key, notification.getKey());
        assertEquals(value2, notification.getValue());

        deSetupServers();
    }

    @Test
    public void testUnsubscribe() throws Exception {
        openServers(new int[] {50000, 50001, 50002, 50003, 50004}, 10, "FIFO");

        clearDB();

        Thread.sleep(1000);

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();

        KVStore kvClient2 = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient2.connect();

        String key = "testKey";
        String value = "testValue";
        kvClient.put(key, value);

        String key2 = "key2";
        String value2 = "value2";
        kvClient.put(key2, value2);

        String key3 = "key3";
        String value3 = "value3";
        kvClient.put(key3, value3);

        kvClient.subscribeToKeyChanges(key);

        Thread.sleep(1000);

        kvClient2.put(key, value2);

        Thread.sleep(1000);

        KVMessage notification = kvClient.getTestNotificationStub();

        assertEquals(key, notification.getKey());
        assertEquals(value2, notification.getValue());

        kvClient.unsubscribeFromKeyChanges(key);

        kvClient2.put(key, value3);

        Thread.sleep(1000);

        KVMessage notification2 = kvClient.getTestNotificationStub();
        assertEquals(key, notification2.getKey());
        assertEquals(value3, notification2.getValue());

        deSetupServers();
    }

    @Test
    public void unsubscribeFromUnsubscribedKey() throws Exception {
        openServers(new int[] {50000, 50001, 50002, 50003, 50004}, 10, "FIFO");

        clearDB();

        Thread.sleep(1000);

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();

        KVStore kvClient2 = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient2.connect();

        String key = "testKey";
        String value = "testValue";
        kvClient.put(key, value);

        String key2 = "key2";
        String value2 = "value2";
        kvClient.put(key2, value2);

        String key3 = "key3";
        String value3 = "value3";
        kvClient.put(key3, value3);

        assertFalse(kvClient.unsubscribeFromKeyChanges(key));

        deSetupServers();
    }

    @Test
    public void testSubscribeToNonExistentKey() throws InterruptedException, IOException {
        openServers(new int[] {50000, 50001, 50002, 50003, 50004}, 10, "FIFO");

        clearDB();

        Thread.sleep(1000);

        kvClient = new KVStore(SERVER_ADDRESS, SERVER_PORT);
        kvClient.connect();

        assertFalse(kvClient.subscribeToKeyChanges("testKey"));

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