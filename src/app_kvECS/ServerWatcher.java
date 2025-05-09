package app_kvECS;

import org.apache.log4j.Logger;
import org.apache.zookeeper.*;


import java.io.IOException;
import java.util.ArrayList;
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
    private List<String> previousChildren = new ArrayList<>(); // Track previous state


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
        List<String> currentChildren = zk.getChildren(BASE_PATH, this);

        // If we have a previous state, compare to detect changes
        if (!previousChildren.isEmpty()) {
            // Detect NEWLY ADDED nodes (in current, not in previous)
            List<String> addedNodes = new ArrayList<>(currentChildren);
            addedNodes.removeAll(previousChildren);

            // Detect DELETED nodes (in previous, not in current)
            List<String> deletedNodes = new ArrayList<>(previousChildren);
            deletedNodes.removeAll(currentChildren);

            // Handle new nodes (creation)
            for (String newNode : addedNodes) {
                LOG.info("New server registered: " + newNode);
                // Optional: Trigger any logic for new nodes
            }

            // Handle deleted nodes
            for (String deletedNode : deletedNodes) {
                handleDeletedNode(deletedNode);
            }
        }



        // Update previous state for next comparison
        previousChildren = currentChildren;
        LOG.info("Currently active servers: " + currentChildren);
    }
    private void handleDeletedNode(String serverName) {
        if (serverName.endsWith("_shutdown")) {
            LOG.debug("Ignoring tombstone deletion: " + serverName);
            return;
        }
        String tombstone = BASE_PATH + "/" + serverName + "_shutdown";
        try {
            if (zk.exists(tombstone, false) != null) {
                // Graceful shutdown (tombstone exists)
                zk.delete(tombstone, -1);
                LOG.info("Graceful shutdown detected for: " + serverName);
            } else {
                // Unexpected crash (no tombstone)
                ecsClient.nodeCrashed(serverName);
                LOG.warn("Crash detected for: " + serverName);
            }
        } catch (Exception e) {
            LOG.error("Error handling deleted node: " + serverName, e);
        }
    }

    @Override
    public void process(WatchedEvent event) {
        LOG.info("ZooKeeper Event: " + event);

        switch (event.getState()) {
            case SyncConnected:
                connectedSignal.countDown();
//                try {
//                    cleanupExistingTombstones();
//                } catch (Exception e) {
//                    LOG.error("Failed to cleanup existing tombstones", e);
//                }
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

        // Handle children changes
        if (event.getType() == Event.EventType.NodeChildrenChanged) {
            try {
                watchServerNodes(); // This now detects additions/deletions
            } catch (KeeperException | InterruptedException e) {
                LOG.error("Failed to reset watch", e);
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
