package app_kvECS;

import org.apache.log4j.Logger;
import org.apache.zookeeper.*;


import java.io.IOException;
import java.util.List;
import java.util.concurrent.CountDownLatch;


import static org.apache.zookeeper.ZooDefs.Ids.OPEN_ACL_UNSAFE;

public class ServerWatcher implements Runnable, Watcher {
    private static final Logger LOG = Logger.getRootLogger();
    private static final int SESSION_TIMEOUT = 15000;
    private static final String BASE_PATH = "/servers";

    private ZooKeeper zk;
    private final ECSClient ecsClient;
    private final CountDownLatch connectedSignal = new CountDownLatch(1);

    public ServerWatcher(ECSClient ecsClient) {
        this.ecsClient = ecsClient;
    }

    @Override
    public void run() {
        try {
            connect();
            ensureBasePathExists();
            watchServerNodes();
        } catch (IOException | InterruptedException | KeeperException e) {
            LOG.error("Failed to initialize ServerWatcher", e);
            Thread.currentThread().interrupt();
        }
    }

    private void connect() throws IOException, InterruptedException {
        zk = new ZooKeeper("localhost:2181", SESSION_TIMEOUT, this);
        connectedSignal.await(); // Wait for connection to be established
    }

    private void ensureBasePathExists() throws KeeperException, InterruptedException {

        if (zk.exists(BASE_PATH, false) == null) {
            try {
                zk.create(BASE_PATH, new byte[0], OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            } catch (KeeperException.NodeExistsException e) {
                LOG.debug("Base path already exists");
            }
        }
    }

    private void watchServerNodes() throws KeeperException, InterruptedException {
        List<String> children = zk.getChildren(BASE_PATH, this);
        LOG.info("Currently active servers: " + children);
    }

    @Override
    public void process(WatchedEvent event) {
        LOG.info("ZooKeeper Event: " + event);

        switch (event.getState()) {
            case SyncConnected:
                connectedSignal.countDown();
                break;
            case Disconnected:
                LOG.warn("Disconnected from ZooKeeper");
                break;
            case Expired:
                LOG.error("Session expired, attempting to reconnect");
                try {
                    reconnect();
                } catch (IOException | InterruptedException e) {
                    LOG.error("Reconnection failed", e);
                    Thread.currentThread().interrupt();
                }
                break;
        }

        if (event.getType() == Event.EventType.NodeChildrenChanged) {
            try {
                watchServerNodes(); // Reset the watch
            } catch (KeeperException | InterruptedException e) {
                LOG.error("Failed to reset watch", e);
                Thread.currentThread().interrupt();
            }
        } else if (event.getType() == Event.EventType.NodeDeleted) {
            String deletedNode = event.getPath();
            String serverName = deletedNode.substring(deletedNode.lastIndexOf('/') + 1);

            // Check for tombstone
            String tombstone = BASE_PATH + "/" + serverName + "_shutdown";
            try {
                if (zk.exists(tombstone, false) != null) {
                    // Graceful shutdown - clean up tombstone
                    zk.delete(tombstone, -1);
                    watchServerNodes();
                    return;
                }
            } catch (Exception e) {
                LOG.error("Failed to delete server", e);

            }
            // If no tombstone -> real crash
            ecsClient.nodeCrashed(serverName);
            try {
                watchServerNodes();
            } catch (KeeperException | InterruptedException e) {
                LOG.error("cannot reset watch", e);
                Thread.currentThread().interrupt();
            }
        }
    }

    private void reconnect() throws IOException, InterruptedException {
        if (zk != null) {
            try {
                zk.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        connect();
        try {
            ensureBasePathExists();
            watchServerNodes();
        } catch (KeeperException | InterruptedException e) {
            LOG.error("Reconnection failed", e);
        }
    }

    public void shutdown() {
        try {
            if (zk != null) {
                zk.close();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
