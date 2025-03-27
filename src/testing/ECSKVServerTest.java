package testing;

import app_kvECS.ECSClient;
import app_kvServer.KVServer;
import client.KVStore;
import logger.LogSetup;
import org.apache.log4j.Level;
import org.junit.Test;

import junit.framework.TestCase;
import shared.messages.KVMessage;
import shared.messages.KVMessageImpl;

import java.io.IOException;

public class ECSKVServerTest extends TestCase {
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
        assert(server.getHashValue() != null);
        server.close();
    }
    @Test
    public void testAddRemoveNode1() throws InterruptedException {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(1000);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(1000);
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(1000);
        server1.close();
        server2.close();
        server3.close();
    }
    @Test
    public void testAddRemoveNode2() throws InterruptedException {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(2000);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(2000);
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(2000);
        server2.close();
        Thread.sleep(2000);
        KVServer server4 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(2000);
        server3.close();
        Thread.sleep(2000);
        KVServer server5 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(2000);
        server4.close();
        Thread.sleep(2000);
        server5.close();
        Thread.sleep(2000);
        server1.close();
        Thread.sleep(2000);
    }
    // Test DataTransfer
    @Test
    public void testServerStopped() throws Exception {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(2000);
        server1.closeServer(); // test function to mimic the situation that the server is initializing
        KVStore client1 = new KVStore("localhost", 50000);
        client1.connect();
        assert(client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_STOPPED); // TODO: SERVER_STOPPED handling
        client1.disconnect();
        server1.close();
    }
    @Test
    public void testWriteLock() throws Exception {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(2000);
        server1.lock(); // mimic the situation when the server is locked
        KVStore client1 = new KVStore("localhost", 50000);
        client1.connect();
        assert(client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_WRITE_LOCK); // TODO: SERVER_WRITE_LOCK handling
        client1.disconnect();
        server1.close();
    }
    @Test
    public void testServerNotResponsible() throws Exception {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(2000);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(2000);
        if(server1.isInRange("foo")) {
            KVStore client1 = new KVStore("localhost", 50001);
            client1.connect();
            assert(client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_NOT_RESPONSIBLE);
            client1.disconnect();
        }
        else if(server2.isInRange("foo")) {
            KVStore client1 = new KVStore("localhost", 50000);
            client1.connect();
            assert(client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_NOT_RESPONSIBLE);
            client1.disconnect();
        }
        server1.close();
        server2.close();
    }

    @Test
    public void testGetKeyRange() throws Exception {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(2000);
        assert(EcsClient.getNodeByKey(server1.getHashValue()).getBlockingQueue().isEmpty());
        assert(server1.getECS().getResponseQueue().isEmpty());
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(4000);
        assert(EcsClient.getNodeByKey(server1.getHashValue()).getBlockingQueue().isEmpty());
        assert(server1.getECS().getResponseQueue().isEmpty());
        assert(EcsClient.getNodeByKey(server2.getHashValue()).getBlockingQueue().isEmpty());
        assert(server2.getECS().getResponseQueue().isEmpty());
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(2000);
        assert(EcsClient.getNodeByKey(server1.getHashValue()).getBlockingQueue().isEmpty());
        assert(server1.getECS().getResponseQueue().isEmpty());
        assert(EcsClient.getNodeByKey(server2.getHashValue()).getBlockingQueue().isEmpty());
        assert(server2.getECS().getResponseQueue().isEmpty());
//        assert(EcsClient.getNodeByKey(server3.getHashValue()).getBlockingQueue().isEmpty());
        assert(server3.getECS().getResponseQueue().isEmpty());
        KVServer server4 = new KVServer(50003, 10, "FIFO");
        Thread.sleep(2000);
        KVServer server5 = new KVServer(50004, 10, "FIFO");
        Thread.sleep(2000);
        KVStore client1 = new KVStore("localhost", 50001);
        client1.connect();
        KVMessageImpl response = (KVMessageImpl) client1.requestKeyRange();
        assert(response.getStatus() == KVMessage.StatusType.KEYRANGE_SUCCESS);
        System.out.println("Client receives response: "+response);
        client1.disconnect();
        server1.close();
        server2.close();
        server3.close();
        server4.close();
        server5.close();
    }

    // TODO: Crash simulation
//    @Test
//    public void testShutdown() throws Exception {
//        KVServer server1 = new KVServer(50000, 10, "FIFO");
//        Thread.sleep(2000);
//        KVServer server2 = new KVServer(50001, 10, "FIFO");
//        Thread.sleep(2000);
//        if(server1.isInRange("foo")) {
//            KVStore client1 = new KVStore("localhost", 50001);
//            client1.connect();
//            assert(client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_NOT_RESPONSIBLE);
//            client1.disconnect();
//            server2.kill();
//            Thread.sleep(2000);
//            KVStore client2 = new KVStore("localhost", 50000);
//            client2.connect();
//            KVMessage response = client2.get("foo");
////            assert(response.getStatus() == KVMessage.StatusType.GET_ERROR);
//            client2.disconnect();
//            server1.close();
//            Thread.sleep(2000);
//        }
//        else if(server2.isInRange("foo")) {
//            KVStore client1 = new KVStore("localhost", 50000);
//            client1.connect();
//            assert(client1.put("foo", "bar").getStatus() == KVMessage.StatusType.SERVER_NOT_RESPONSIBLE);
//            client1.disconnect();
//            server1.kill();
//            Thread.sleep(2000);
//            KVStore client2 = new KVStore("localhost", 50001);
//            client2.connect();
//            KVMessage response = client2.get("foo");
////            assert(response.getStatus() == KVMessage.StatusType.GET_ERROR);
//            client2.disconnect();
//            server2.close();
//            Thread.sleep(2000);
//        }
//    }

    @Test
    public void testNTSSetup() throws IOException, InterruptedException {
        KVServer server1 = new KVServer(50000, 10, "FIFO");
        Thread.sleep(2000);
        KVServer server2 = new KVServer(50001, 10, "FIFO");
        Thread.sleep(2000);
        KVServer server3 = new KVServer(50002, 10, "FIFO");
        Thread.sleep(2000);
        KVServer server4 = new KVServer(50003, 10, "FIFO");
        Thread.sleep(2000);
        KVServer server5 = new KVServer(50004, 10, "FIFO");
        Thread.sleep(2000);
        Thread.sleep(4000);
        KVStore client1 = new KVStore("localhost", 50000);
        client1.connect();
        client1.disconnect();
        KVStore client2 = new KVStore("localhost", 50001);
        client2.connect();
        client2.disconnect();
        KVStore client3 = new KVStore("localhost", 50002);
        client3.connect();
        client3.disconnect();
        KVStore client4 = new KVStore("localhost", 50003);
        client4.connect();
        client4.disconnect();
        KVStore client5 = new KVStore("localhost", 50004);
        client5.connect();
        client5.disconnect();
        client1.connect();
        System.out.println("Client receives keyrange: "+client1.requestKeyRange().getValue());

    }
}
