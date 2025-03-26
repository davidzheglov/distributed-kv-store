package ecs;

import app_kvECS.ECSClient;
import org.apache.log4j.Logger;
import shared.HashHelper;
import shared.messages.ECSMessage;
import shared.messages.IECSMessage;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class ECSNode extends Thread implements IECSNode {
    private ECSClient ECS;
    private static Logger logger = Logger.getRootLogger();
    private Socket server;
    private InputStream is;
    private OutputStream os;
    private boolean running;
    private String nodeHost;
    private int nodePort;
    private String hashValue;
    private String prevNodeHashValue; // the range of ECSNode covers, default is itself - 1, ie the whole ring

    private boolean receiveMsg;
    private IECSMessage.Status_ECS_Type response;

    private ReentrantLock lock = new ReentrantLock();
    private Condition initializing = lock.newCondition();
    private Condition transferring = lock.newCondition();
    private Condition computing = lock.newCondition();
    private boolean computeHash = true;

    public ECSNode(ECSClient ECS, Socket server) {
        this.server = server;
        this.ECS = ECS;
        try {
            is = server.getInputStream();
            os = server.getOutputStream();
        } catch (IOException e) {
            logger.error("Fail to obtain i/o stream with the server: ", e);
        }
        this.start();
        lock.lock();
        while(computeHash) {
            try {
                computing.await();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
        lock.unlock();
    }

    @Override
    public String getNodeName() {
        return getNodeHost() + " " + getNodePort();
    }

    @Override
    public String getNodeHost() {
        return nodeHost;
    }

    @Override
    public int getNodePort() {
        return nodePort;
    }

    @Override
    public String[] getNodeHashRange() {
        String[] hashRange = new String[2];
        hashRange[0] = getPrevNodeHashValue();
        hashRange[1] = getNodeHashVal();
        return hashRange;
    }

    public String getNodeHashVal() {
        return hashValue;
    }


    public String getPrevNodeHashValue() {
        return prevNodeHashValue;
    }

    public void setPrevNodeHashValue(String prevNodeHashValue) {
        String result = new BigInteger(prevNodeHashValue, 16).add(BigInteger.ONE).toString(16);
        while(result.length() < 32) {
            result = "0" + result;
        }
        this.prevNodeHashValue = result;
    }

    @Override
    public int compareTo(IECSNode o) {
        return new BigInteger(getNodeHashVal(), 16).compareTo(new BigInteger(o.getNodeHashVal(), 16));
    }

    @Override
    public void run() {
        running = true;
        while(running) {
            ECSMessage msg = null; // receive msg from server
            try {
                msg = ECSMessage.fromInputStream(is);
                receiveMsg = true;
                if(msg != null) response = handleMsg(msg);
            } catch (IOException e) {
//                logger.error("Fail to receive message: ", e);
            }
        }
    }

    public void close() {
        running = false;
        if (is != null) {
            try {
                is.close();
            } catch (IOException e) {
                logger.error("ECSNode: Error in closing inputStream", e);
            }
            is = null;
        }
        if (os != null) {
            try {
                os.close();
            } catch (IOException e) {
                logger.error("ECSNode: Error in closing outputStream",e);
            }
            os = null;
        }
        if (server != null) {
            try {
                server.close();
            } catch (IOException e) {
                logger.error("ECSNode: Error in closing ECS to Server connection");
            }
            server = null;
            logger.info("ECS to Server connection closed");
        }
//        assert is == null;
//        assert os == null;
//        assert server.isClosed();
    }

    // Abandoned, use ECSMessage format
//    private String readMsg() {
//        byte[] buffer = new byte[1024];
//        int len = 0;
//        try {
//            len = is.read(buffer);
//        } catch (IOException e) {
//            logger.error("Fail to receive message: ", e);
//            return null;
//        }
//        if(len == -1) {
//            return null;
//        }
//        String msg = new String(buffer, 0, len);
//        return msg;
//    }

    private IECSMessage.Status_ECS_Type handleMsg(ECSMessage msg) {
        lock.lock();
        IECSMessage.Status_ECS_Type messageType = msg.getMessageType();
        logger.info("ECSNode: Received MessageType: "+messageType);
        switch (messageType) {
            case SUCCESS:
            case SERVER_LOCKED:
            case SERVER_UNLOCKED:
            case SERVER_STOPPED:
//            case METADATA_UPDATED:
                initializing.signal();
                break;
            // unlock
            case TRANSFER_COMPLETE:
                transferring.signal();
                unlock();
                break;
            case CLOSE:
                receiveMsg = false;
                ECS.removeNode(this);
                break;
            case FAILURE:
                receiveMsg = false;
                logger.error("Failure to handle message: "+ msg);
                break;
            case KEYRANGE:
                receiveMsg = false;
                sendMetadata(ECS.getNodes().toString());
                break;
            case CONNECT:
                String tmp = msg.getHostName();
                try {
                    nodeHost = InetAddress.getByName(tmp).toString();
                } catch (UnknownHostException e) {
                    throw new RuntimeException(e);
                }
                nodePort = Integer.parseInt(msg.getHostPort());
                hashValue = HashHelper.toMD5Hash(getNodeName());
                setPrevNodeHashValue(hashValue);
                logger.info("ECSNode: Finish initialization");
                computeHash = false;
                computing.signal();
                break;
            default:
                receiveMsg = false;
                logger.error("ECSNode: Received unknown message type: "+ messageType);
        }
        lock.unlock();

        return messageType;
    }

    private void sendMsg(String msg) {
        try {
            os.write(msg.getBytes());
            logger.info("ECSNode: Sent Message to "+getNodeName()+" "+msg);
        } catch (IOException e) {
            logger.error("ECSNode: Fail to send message: "+msg, e);
        }
    }

    public void init() {
        lock.lock();
        String msg = "INIT " + hashValue + " " + prevNodeHashValue;
        sendMsg(msg);
        try {
            while(!receiveMsg && (response != IECSMessage.Status_ECS_Type.SUCCESS)) {
                initializing.await(); // block until initialize success
            }
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        receiveMsg = false;
        lock.unlock();
    }

    public void transfer(String rangeTo, String dest) {
        lock.lock();
        String msg = "TRANSFER " + rangeTo + " " + dest; // transfer data from some hash to the end (eg 0x1230 to the end(0x1234)) to destination server
        sendMsg(msg);
        try {
            while(!receiveMsg && (response != IECSMessage.Status_ECS_Type.TRANSFER_COMPLETE)) {
                transferring.await(); // block until transfer complete
            }
            logger.info("ECSNode: TRANSFER_COMPLETE acknowledged");
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        receiveMsg = false;
        lock.unlock();
    }

//    public void updateMetadata(String metadata) {
//        String msg = "UPDATE_METADATA "+metadata;
//        sendMsg(msg);
//    }

    public void sendMetadata(String metadata) {
        String msg = "KEYRANGE_SUCCESS "+metadata;
        sendMsg(msg);
    }

    public void lock() {
        String msg = "LOCK";
        sendMsg(msg);
    }

    public void unlock() {
        String msg = "UNLOCK";
        sendMsg(msg);
    }
}
