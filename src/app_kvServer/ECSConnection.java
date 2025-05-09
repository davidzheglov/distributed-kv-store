package app_kvServer;

import org.apache.log4j.Logger;
import shared.ServerNodes.ServerNode;
import shared.ServerNodes.StringToTreeMapConverter;
import shared.messages.ECSMessage;
import shared.messages.IECSMessage;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class ECSConnection extends Thread{
    private static Logger logger = Logger.getRootLogger();

    private KVServer server;
    private Socket ECS;
    private OutputStream outputStream;
    private InputStream inputStream;
    private boolean running;
    private BlockingQueue<ECSMessage> responseQueue;

    private ReentrantLock lock = new ReentrantLock();
    private Condition connecting = lock.newCondition();
    private boolean connected = false;
    private Condition closing = lock.newCondition();
    private boolean closeAllowed = false;

    private String serverAddr;
    private int serverPort;
    private int VnodeNum = 1;

    public BlockingQueue<ECSMessage> getResponseQueue() {
        return responseQueue;
    }

    public ECSConnection(KVServer server, String addr, int port, String serverAddr, int serverPort, int VnodeNum) {
        this.server = server;
        this.VnodeNum = VnodeNum;
        this.serverAddr = serverAddr;
        this.serverPort = serverPort;
        responseQueue = new LinkedBlockingQueue<ECSMessage>();
        try {
            ECS = new Socket(addr, port);
            outputStream = ECS.getOutputStream();
            inputStream = ECS.getInputStream();
            logger.info("Connection between server to ECS established");
            this.start();
        } catch (IOException e) {
            logger.error("Fail to establish connection: ", e);
        }
    }

    public void connect() {
        String msg = "CONNECT "+serverAddr+" "+serverPort+" "+VnodeNum;
        sendMsg(msg);
    }

    @Override
    public void run() {
        setRunning(true);
        while (isRunning()) {
            try {
                ECSMessage msg = ECSMessage.fromInputStream(inputStream);
                if (msg != null) {
                    logger.info("ECSConnection receives "+msg);
                    responseQueue.put(msg);
                    handleMsg(msg);
                }
            } catch (Exception e) {
                if(inputStream != null) {
                    logger.error("Fail to receive message: ", e); // Ignore this, testing
                    e.printStackTrace();
                    close();
                }
            }
        }
    }

    public void close() {
        try {
            server.setECS(null);
            inputStream.close();
            outputStream.close();
            ECS.close();
            running = false;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public void setRunning(boolean run) {
        this.running = run;
    }

    public boolean isRunning() {
        return this.running;
    }

    private void handleMsg(ECSMessage msg) throws Exception {
        IECSMessage.Status_ECS_Type messageType = msg.getMessageType();
        switch (messageType) {
            case INIT:
                lock.lock();
                server.initVnodes(msg.getHashValue(), msg.getPrevNodeHashValue());
                server.openServer();
                success();
                responseQueue.take();
                connected = true;
                connecting.signal();
                lock.unlock();
                break;
            case TRANSFER:
                server.transfer(msg.getRangeFrom(), msg.getRangeTo(), msg.getDestinationServer());
//                logger.info("ECSConnection: Initiating transfer of data to "+msg.getDestinationServer());
                responseQueue.take();
//                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");
                break;
            case LOCK:
                server.lock();
                serverLocked();
                responseQueue.take();
//                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");
                break;
            case UNLOCK:
                server.unlock();
                serverUnlocked();
                responseQueue.take();
//                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");
                break;
            case KEYRANGE_UPDATE:
                if (msg.getDetails() == null) return;
                TreeMap<String, ServerNode> writeMetadata = StringToTreeMapConverter.convert(msg.getDetails());
                server.updateWriteMetadata(writeMetadata);
//                success();
                responseQueue.take();
                break;
            case KEYRANGE_READ_UPDATE:
                if (msg.getDetails() == null) return;
                TreeMap<String, ServerNode> readMetadata = StringToTreeMapConverter.convert(msg.getDetails());
                server.updateReadMetadata(readMetadata);
//                success();
                responseQueue.take();
                break;
//            case SETUP_INCOMING:
//                handleSetup();
//                responseQueue.take();
////                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");
//                break;
            case CLOSE_CONFIRM:
                lock.lock();
                responseQueue.take();
                closeAllowed = true;
                closing.signal();
                lock.unlock();
                break;
            default:
                responseQueue.take();
//                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");
                logger.error("ECSConnection: Received unknown message type: "+ messageType);
        }
    }

//    private void handleSetup() {
//        server.receiveTransfer();
//        String message = "SETUP_SUCCESS";
//        sendMsg(message);
//    }

    private void sendMsg(String msg) {
        try {
            outputStream.write(msg.getBytes());
            outputStream.flush();
            logger.info("ECSConnection sends "+msg);
        } catch (IOException e) {
            logger.error("Fail to write message", e);
        }
    }

    public void transferComplete() {
        String msg = "TRANSFER_COMPLETE";
        sendMsg(msg);
    }

    public void closeNotify() {
        String msg = "CLOSE";
        sendMsg(msg);
        try {
            lock.lock();
            while(!closeAllowed) {
                closing.await();
            }
//            logger.debug("ECSConnection: take msg "+response.getMessageType()+" into responseQueue");
            lock.unlock();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

//    public ECSMessage requestWriteMetadata() throws IOException {
//        String msg = "KEYRANGE";
//        sendMsg(msg);
//        try {
//            // logger.debug("ECSConnection: take msg "+response.getMessageType()+" into responseQueue");
//            return responseQueue.take();
//        } catch (InterruptedException e) {
//            throw new RuntimeException(e);
//        }
//    }
//
//    public ECSMessage requestReadMetadata() throws IOException {
//        String msg = "KEYRANGE_READ";
//        sendMsg(msg);
//        try {
//            // logger.debug("ECSConnection: take msg "+response.getMessageType()+" into responseQueue");
//            return responseQueue.take();
//        } catch (InterruptedException e) {
//            throw new RuntimeException(e);
//        }
//    }

    public void success() {
        String msg = "SUCCESS";
        sendMsg(msg);
    }

    public void serverLocked() {
        String msg = "SERVER_LOCKED";
        sendMsg(msg);
    }

    public void serverUnlocked() {
        String msg = "SERVER_UNLOCKED";
        sendMsg(msg);
    }
}
