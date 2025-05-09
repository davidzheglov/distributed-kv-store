package app_kvServer;

import app_kvECS.ECSClient;
import ecs.ECSNode;
import org.apache.log4j.Logger;
import shared.messages.ECSMessage;
import shared.messages.IECSMessage;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class ECSServerConnection extends Thread {
    private static Logger logger = Logger.getRootLogger();

    private ECSClient ECS;
    private Socket serverConn;
    private InputStream is;
    private OutputStream os;

    private List<ECSNode> nodes = new ArrayList<>();

    private ReentrantLock lock = new ReentrantLock();
    private Condition closing = lock.newCondition();
    private boolean close_able = false;

    private BlockingQueue<ECSMessage> blockingQueue = new LinkedBlockingQueue<>();

    boolean running = true;
    public ECSServerConnection(ECSClient ECS, Socket serverConn) {
        this.ECS = ECS;
        this.serverConn = serverConn;
        try {
            is = serverConn.getInputStream();
            os = serverConn.getOutputStream();
        } catch (IOException e) {
            logger.error("Fail to obtain i/o stream with the server: ", e);
            close();
        }
    }
    @Override
    public void run() {
        while(running) {
            ECSMessage msg = null; // receive msg from server
            try {
                msg = ECSMessage.fromInputStream(is);
                if(msg != null) {
                    logger.info("ECSServerConnection receives msg: "+msg);
                    blockingQueue.put(msg);
                    handleMsg(msg);
                }
            } catch (Exception e) {
                logger.error("Fail to receive message: ", e);
                close();
            }
        }
    }

    public void addNode(ECSNode node, int index) {
        nodes.add(index, node);
    }


    private IECSMessage.Status_ECS_Type handleMsg(ECSMessage msg) throws InterruptedException {
//        logger.debug(Thread.currentThread()+": handleMsg() is holding the lock in ECSNode");
        IECSMessage.Status_ECS_Type messageType = msg.getMessageType();
        switch (messageType) {
            case SUCCESS:
            case SERVER_LOCKED:
            case SERVER_UNLOCKED:
            case SERVER_STOPPED:
                break;
            // unlock
            case TRANSFER_COMPLETE:
                break;
            case CLOSE:
                lock.lock();
                logger.debug(Thread.currentThread()+": CLOSE is holding the lock in ECSNode");
                blockingQueue.take();
                while(!close_able) {
                    closing.await();
                }
                new Thread() {
                    @Override
                    public void run() {
//                        logger.debug("Going to call removeNode() in ECSNode...");
                        for (ECSNode node : nodes) {
                            ECS.removeNode(node);
                        }
                        closeConfirm();
                    }
                }.start();
                lock.unlock();
                break;
            case FAILURE:
//                logger.error("Failure to handle message: "+ msg);
                blockingQueue.take();
                break;
            case KEYRANGE:
                sendWriteMetadata(ECS.getWriteMetadata());
                blockingQueue.take();
                break;
            case KEYRANGE_READ:
                sendReadMetadata(ECS.getReadMetadata());
                blockingQueue.take();
                break;
            default:
                blockingQueue.take();
                logger.error("Received unknown message type: "+ messageType);
        }
        return messageType;
    }

    private void sendMsg(String msg) {
        try {
            logger.info("ECSServerConnection send message to KVServer: "+ msg);
            os.write(msg.getBytes());
            os.flush();
        } catch (IOException e) {
            logger.error("Fail to send message: "+msg, e);
        }
    }

    public void init(String hashValue, String prevNodeHashValue, int VnodeNum) {
        lock.lock();
        close_able = false;
        String msg = "INIT " + hashValue + " " + prevNodeHashValue + " " + VnodeNum;
        sendMsg(msg);
        try {
            blockingQueue.take();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        closing.signal();
        close_able = true;
        lock.unlock();
    }

    public void transfer(String rangeFrom, String rangeTo, String dest) {
        close_able = false;
        String msg = "TRANSFER " + rangeFrom + " " + rangeTo + " " + dest; // transfer data from some hash to the end (eg 0x1230 to the end(0x1234)) to destination server
        sendMsg(msg);
        try {
            blockingQueue.take();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public void lock() {
        String msg = "LOCK";
        sendMsg(msg);
        try {
            blockingQueue.take();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public void unlock() {
        String msg = "UNLOCK";
        sendMsg(msg);
        try {
//            System.out.println(blockingQueue.take());
            blockingQueue.take();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public void closeConfirm() {
        String msg = "CLOSE_CONFIRM";
        sendMsg(msg);
    }

    public void sendWriteMetadata(String metadata) {
        String msg = "KEYRANGE_UPDATE "+metadata;
        sendMsg(msg);
    }

    public void sendReadMetadata(String metadata) {
        String msg = "KEYRANGE_READ_UPDATE "+metadata;
        sendMsg(msg);
    }

    public void close() {
        running = false;
        if (is != null) {
            try {
                is.close();
            } catch (IOException e) {
                logger.error("Error in closing inputStream", e);
            }
            is = null;
        }
        if (os != null) {
            try {
                os.close();
            } catch (IOException e) {
                logger.error("Error in closing outputStream",e);
            }
            os = null;
        }
        if (serverConn != null) {
            try {
                serverConn.close();
            } catch (IOException e) {
                logger.error("Error in closing ECS to KVServer connection", e);
            }
            serverConn = null;
            logger.info("ECS to KVServer connection closed");
        }
    }
}
