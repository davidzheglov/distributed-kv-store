package app_kvServer;

import org.apache.zookeeper.*;
import org.apache.log4j.Logger;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.apache.zookeeper.ZooDefs.Ids.OPEN_ACL_UNSAFE;

// TODO: ZooKeeper reused some ports?
public class ServerRegister implements Watcher, Runnable {
    private static final Logger logger = Logger.getLogger(ServerRegister.class);
    private static final String SERVERS_PATH = "/servers";
    private static final int SESSION_TIMEOUT = 15000;
    private static final int CONNECTION_TIMEOUT = 5000;

    private ZooKeeper zk;
    private String serverName;
    private CountDownLatch connectedSignal = new CountDownLatch(1);

    public ServerRegister(String serverName) {
        this.serverName = serverName;
        //new Thread(this).start(); // Don't run in constructor
    }

    @Override
    public void run() {
        try {
            connectToZooKeeper();
            ensureBasePathsExist();
            registerServer();
        } catch (Exception e) {
            logger.error("Failed to register server", e);
            // Implement retry logic here
        }
    }

    private void connectToZooKeeper() throws IOException, InterruptedException {
        zk = new ZooKeeper("localhost:2181", SESSION_TIMEOUT, this);
        if (!connectedSignal.await(CONNECTION_TIMEOUT, TimeUnit.MILLISECONDS)) {
            throw new IOException("ZooKeeper connection timeout");
        }
    }

    private void ensureBasePathsExist() throws KeeperException, InterruptedException {
        if (zk.exists(SERVERS_PATH, false) == null) {
            try {
                zk.create(SERVERS_PATH, new byte[0], OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            } catch (KeeperException.NodeExistsException e) {
                // Another server created it first
                logger.debug("Servers path already exists");
            }
        }
    }

    private void registerServer() throws KeeperException, InterruptedException {
        String nodePath = SERVERS_PATH + "/" + serverName;
        try {
            zk.create(nodePath,
                    serverName.getBytes(),
                    OPEN_ACL_UNSAFE,
                    CreateMode.EPHEMERAL);
            logger.info("Registered server node: " + nodePath);
        } catch (KeeperException.NodeExistsException e) {
            logger.warn("Server node already exists: " + nodePath);
            // Verify our registration is still valid
            if (!serverName.equals(new String(zk.getData(nodePath, false, null)))) {
                throw new IllegalStateException("Node exists with different data");
            }
        }
    }

    @Override
    public void process(WatchedEvent event) {
        if (event.getState() == Event.KeeperState.SyncConnected) {
            connectedSignal.countDown();
        } else if (event.getState() == Event.KeeperState.Expired) {
            logger.error("ZooKeeper session expired - attempting to reconnect");
            try {
                reconnect();
            } catch (Exception e) {
                logger.error("Reconnection failed", e);
            }
        }
    }

    private void reconnect() throws Exception {
        if (zk != null) {
            zk.close();
        }
        connectToZooKeeper();
        registerServer(); // Recreate ephemeral node
    }

    public void close() throws InterruptedException {
        try {
            if (zk != null && serverName != null) {
                // 1. Create PERSISTENT tombstone first
                String tombstonePath = SERVERS_PATH + "/" + serverName + "_shutdown";
                zk.create(tombstonePath, "GRACEFUL".getBytes(), OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);

                // 2. Then delete the ephemeral node (triggers watchers)
                zk.delete(SERVERS_PATH + "/" + serverName, -1);
            }
        } catch (Exception e) {
            logger.error("Shutdown error", e);
        } finally {
            if (zk != null) {
                zk.close();
            }
        }
    }
}
