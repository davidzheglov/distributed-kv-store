package app_kvECS;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.*;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;

import app_kvServer.ECSServerConnection;
import app_kvServer.ServerConnection;
import ecs.ECSNode;
import logger.LogSetup;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import shared.messages.ECSMessage;

public class ECSClient extends Thread implements IECSClient {
    private static Logger logger = Logger.getRootLogger();

    private static boolean running;

    private ReentrantLock lock = new ReentrantLock();
    private Condition operation = lock.newCondition();
    private static boolean idle = true;

    private ServerWatcher watcher;

    public ServerWatcher getWatcher() {
        return watcher;
    }

    private List<ECSServerConnection> serverConnections = new ArrayList<>();
    private static TreeMap<String, ECSNode> nodes = new TreeMap<String, ECSNode>() {
//        @Override
//        public String toString() {
//            StringBuilder stb = new StringBuilder();
//            for (Map.Entry<String, ECSNode> entry : this.entrySet()) {
//                ECSNode node = entry.getValue();
//                String[] nodeHashRange = node.getNodeHashRange();
//                String nodeAddr = node.getNodeHost();
//                String nodePort = Integer.toString(node.getNodePort());
//                stb.append(nodeHashRange[0])
//                        .append(",")
//                        .append(nodeHashRange[1])
//                        .append(",")
//                        .append(nodeAddr)
//                        .append(":")
//                        .append(nodePort)
//                        .append(";");
//            }
//            return stb.toString();
//        }
    };
    private static int port = 8085; // default port number 8085
    private static InetAddress bindAddr;
    private ServerSocket ECS;

    static {
        try {
            bindAddr = InetAddress.getByName("localhost");
        } catch (UnknownHostException e) {
            throw new RuntimeException(e);
        }
    }

    public ECSClient(int port) {
        this.port = port;
        this.start();
    }

    @Override
    public void run() {
        try {
            ECS = new ServerSocket(port, 50, bindAddr);
        } catch (IOException e) {
            logger.error("Fail to start ECS service: ", e);
        }
        this.watcher = new ServerWatcher(this);
        new Thread(this.watcher).start();
        running = true;
        while(running) {
            try {
                Socket incomingServer = ECS.accept();
                lock.lock();
                logger.debug("run() is holding the lock in ECSClient");
                while(!idle) {
                    operation.await();
                }
                idle = false;
                InputStream inputStream = incomingServer.getInputStream();
                ECSMessage msg = ECSMessage.fromInputStream(inputStream);

                String host = msg.getHostName();
                int port = Integer.parseInt(msg.getHostPort());
                int VnodeNum = Integer.parseInt(msg.getVnodeNum());

                ECSServerConnection serverHandler = new ECSServerConnection(this, incomingServer);
                serverConnections.add(serverHandler);
                serverHandler.start();

                for (int i = 0; i < VnodeNum; i++) {
                    ECSNode node = new ECSNode(serverHandler, host, port, i);
                    addNode(node);
                    serverHandler.addNode(node, i);
                }
                broadcastWriteMetadata();
                broadcastReadMetadata();
                idle = true;
                operation.signal();
                logger.debug("run() releases the lock in ECSClient");
                lock.unlock();
            } catch (IOException e) {
                if(!ECS.isClosed()) logger.error("Error when connecting to ECS from server: ", e);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private void broadcastWriteMetadata() {
        String writeMetadata = getWriteMetadata();
        logger.debug("broadcast write metadata to the server: "+writeMetadata);
        for (ECSServerConnection serverConnection : serverConnections) {
            serverConnection.sendWriteMetadata(writeMetadata);
        }
    }

    private void broadcastReadMetadata() {
        String readMetadata = getReadMetadata();
        logger.debug("broadcast read metadata to the server: "+readMetadata);
        for (ECSServerConnection serverConnection : serverConnections) {
            serverConnection.sendReadMetadata(readMetadata);
        }
    }

    @Override
    public ECSNode addNode(ECSNode node) {
//        rehashing = true;
        nodes.put(node.getNodeHashVal(), node);
        ECSNode nextNode = getNextNode(node);
        ECSNode previousNode = getPreviousNode(node);
        if(nextNode != null) {
            String rangeFrom = nextNode.getPrevNodeHashValue();
            String rangeTo = node.getNodeHashVal();
            transportMsg(node, nextNode, rangeFrom, rangeTo);
            nextNode.setPrevNodeHashValue(node.getNodeHashVal());
            nextNode.init();
        }
        if(previousNode != null) {
            node.setPrevNodeHashValue(previousNode.getNodeHashVal());
        }
        node.init();
        logger.info("Node "+node.getNodeName()+" added");
        return node;
    }

    @Override
    public boolean removeNode(ECSNode node) {
        lock.lock();
        logger.debug(Thread.currentThread()+": removeNode() is holding the lock in ECSClient");
        if(!idle) {
            try {
                operation.await();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
        idle = false;
        ECSNode nextNode = getNextNode(node);
        ECSNode previousNode = getPreviousNode(node);
        if(nextNode != null && previousNode != null) {
            String rangeFrom = node.getPrevNodeHashValue();
            String rangeTo = node.getNodeHashVal();
            transportMsg(node, nextNode, rangeFrom, rangeTo);
            nextNode.setPrevNodeHashValue(node.getPrevNodeHashValue());
            nextNode.init();
        }
        nodes.remove(node.getNodeHashVal());
        idle = true;
        operation.signal();
        lock.unlock();
//        logger.info("ECSClient: node "+node.getNodeName()+" removed");
        logger.debug(Thread.currentThread()+": removeNode() released the lock");

        try {
            Thread.sleep(5);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        broadcastWriteMetadata();
        try {
            Thread.sleep(5);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        broadcastReadMetadata();

        logger.info("Node "+node.getNodeName()+" removed");
        return true;
    }

    private ECSNode getNextNode(ECSNode node) {
        Map.Entry<String, ECSNode> nextEntry = nodes.higherEntry(node.getNodeHashVal());
        ECSNode nextNode = (nextEntry != null)? nextEntry.getValue() : null;
        if (nextNode == null) {
            nextNode = nodes.firstEntry().getValue(); // node may cross the ring
        }
        if(nextNode == node) { // can be no next node
            return null;
        }
        return nextNode;
    }

    private ECSNode getPreviousNode (ECSNode node) {
        Map.Entry<String, ECSNode> previousEntry = nodes.lowerEntry(node.getNodeHashVal());
        ECSNode previousNode = (previousEntry != null)? previousEntry.getValue() : null;
        if (previousNode == null) {
            previousNode = nodes.lastEntry().getValue(); // node may cross the ring
        }
        if(previousNode == node) { // can be no previous node
            return null;
        }
        return previousNode;
    }

//    public ECSNode getResponsibleNode(String key) {
//        String hash = HashHelper.toMD5Hash(key);
//        Map.Entry<String, ECSNode> entry = nodes.floorEntry(key);
//        ECSNode node = (entry != null)? entry.getValue() : null;
//        if(node == null) {
//            node = nodes.lastEntry().getValue();
//        }
//        return node;
//    }

    public String getWriteMetadata() {
        StringBuilder stb = new StringBuilder();
        for (Map.Entry<String, ECSNode> entry : nodes.entrySet()) {
            ECSNode node = entry.getValue();
            String[] nodeHashRange = node.getNodeHashRange();
            String nodeAddr = node.getNodeHost();
            String nodePort = Integer.toString(node.getNodePort());
            stb.append(nodeHashRange[0])
                    .append(",")
                    .append(nodeHashRange[1])
                    .append(",")
                    .append(nodeAddr)
                    .append(":")
                    .append(nodePort)
                    .append(";");
        }
        return stb.toString();
    }

    public String getReadMetadata() {
        StringBuilder stb = new StringBuilder();
        for (Map.Entry<String, ECSNode> entry : nodes.entrySet()) {
            ECSNode node = entry.getValue();
            String[] nodeHashRange = {null, node.getNodeHashVal()};
            if(nodes.size() == 1) {
                nodeHashRange[0] = node.getPrevNodeHashValue();
            }
            else if(nodes.size() == 2) {
                nodeHashRange[0] = getPreviousNode(node).getPrevNodeHashValue();
            }
            else {
                nodeHashRange[0] = getPreviousNode(getPreviousNode(node)).getPrevNodeHashValue();
            }
            String nodeAddr = node.getNodeHost();
            String nodePort = Integer.toString(node.getNodePort());
            stb.append(nodeHashRange[0])
                    .append(",")
                    .append(nodeHashRange[1])
                    .append(",")
                    .append(nodeAddr)
                    .append(":")
                    .append(nodePort)
                    .append(";");
        }
        return stb.toString();
    }

    private void transportMsg(ECSNode senderNode, ECSNode receiverNode, String rangeFrom, String rangeTo) {
        if(Objects.equals(senderNode.getNodeHost(), receiverNode.getNodeHost()) && (senderNode.getNodePort() == receiverNode.getNodePort())) {
            return;
        }
//        logger.debug("ECSClient: Send lock to receiverNode");
        receiverNode.lock();
//        logger.debug("ECSClient: Send lock to senderNode");
        senderNode.lock();
        String dest = receiverNode.getNodeHost()+":"+receiverNode.getNodePort();
        senderNode.transfer(rangeFrom, rangeTo, dest);
        receiverNode.unlock();
        senderNode.unlock();
//        logger.info("ECSClient: Transfer complete acknowledged");
    }

//    public void broadcastMetadata() {
//        // broadcast update to all node
//        nodes.forEach((hashValue, node)->node.updateMetadata(nodes.toString()));
//    }

    public void nodeCrashed(String znodePath) {
        lock.lock();
        try {
            // Extract server info from znodePath
            String serverName = znodePath.substring(znodePath.lastIndexOf('/') + 1);

            // Find corresponding node
            ECSNode crashedNode = nodes.values().stream()
                    .filter(n -> (n.getNodeHost() + ":" + n.getNodePort()).equals(serverName))
                    .findFirst()
                    .orElse(null);

            if (crashedNode != null) {
                logger.error("Detected crashed node: " + serverName);

                // Immediate removal without transfer
                nodes.remove(crashedNode.getNodeHashVal());

                // Update successor's predecessor
                ECSNode nextNode = getNextNode(crashedNode);
                if (nextNode != null) {
                    ECSNode prevNode = getPreviousNode(crashedNode);
                    nextNode.setPrevNodeHashValue(prevNode != null ?
                            prevNode.getNodeHashVal() :
                            nodes.lastEntry().getValue().getNodeHashVal());
                    nextNode.init();
                }
            }
        } finally {
            lock.unlock();
        }
    }


    @Override
    public Map<String, ECSNode> getNodes() {
        return nodes;
    }

    @Override
    public ECSNode getNodeByKey(String Key) {
        return nodes.get(Key);
    }

    public void close() {
        running = false;
        try {
            ECS.close();
            logger.info("ECS ServerSocket closed");
        } catch (IOException e) {
            logger.error("Fail to close down ECS ServerSocket: ", e);
        }
        serverConnections.forEach(serverConnection ->  {
            serverConnection.close();
        });
        nodes.clear();
        logger.info("ECSNodes closed");
    }

    public static void printHelpCLI() {
        System.out.println("List of command line parameters: ");
        System.out.println("-p\t\tSets the port of the server");
        System.out.println("-a\t\tWhich address the server should listen to, set the default to localhost");
        System.out.println("-l\t\tRelative path of the logfile, e.g., “echo.log”, set the default to be current directory");
        System.out.println("-ll\t\tLoglevel, e.g., INFO, ALL, …, set the default to be ALL");
        System.out.println("-h\t\tDisplay the help");
    }
    public static void main(String[] args) {
        String logdir = "logs/ECSClient.log";
        Level loglevel = Level.ALL;
        for (int i = 0; i < args.length; i++) {
            String key = args[i];
            if(key.equals("-a")) {
                i++;
                try {
                    bindAddr = InetAddress.getByName(args[i]);
                } catch (UnknownHostException e) {
                    throw new RuntimeException("You have entered an invalid address! Try another address");
                }
            }
            else if(key.equals("-p")) {
                i++;
                int p;
                try {
                    p = Integer.parseInt(args[i]);
                } catch (NumberFormatException e) {
                    throw new RuntimeException("You have entered an invalid port number! Try another port number");
                }
                if (p < 1024) {
                    System.out.println("You have entered an invalid port number! Try another port number" +
                            " (Note: The port number has to be larger than 1024)");
                    System.exit(1);
                }
                port = p;
            }
            else if(args[i].equals("-l")) {
                i++;
                logdir = args[i];
            }
            else if(args[i].equals("ll")) {
                i++;
                loglevel = Level.toLevel(args[i]);
            }
            else if(args[i].equals("-h")) {
                printHelpCLI();
            }
        }
        try {
            // Initialize Log4j
            new LogSetup(logdir, loglevel); // Log to both console and file
            logger.info("Log4j initialized successfully.");
        } catch (IOException e) {
            System.out.println("Error! Unable to initialize logger!");
            e.printStackTrace();
        }

        ECSClient ECS = new ECSClient(port);
        Runtime.getRuntime().addShutdownHook(new Thread() {
            @Override
            public void run() {
                ECS.close();
            }
        });

        // possible to add some available command but not necessary
//        String cmd = "";
//        while(!cmd.equals("quit")) {
//            System.out.print("ECS> ");
//            Scanner sc = new Scanner(System.in);
//            cmd = sc.next();
//            executeCmd();
//        }
    }

//    private static void executeCmd() {
//        printHelpCmd();
//    }
//
//    private static void printHelpCmd() {
//        System.out.println("List of commands available: ");
//        System.out.println("list\tlist out the servers available");
//        System.out.println("add <name> <port> <cacheStrategy> <cacheSize>");
//        System.out.println("transfer <from> <to> ");
//    }
}
