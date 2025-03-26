package app_kvServer;

import logger.LogSetup;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import shared.messages.ECSMessage;
import shared.messages.IECSMessage;
import shared.messages.KVMessage;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.Arrays;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class ECSConnection extends Thread{
    private static Logger logger = Logger.getRootLogger();

    private KVServer server;
    private Socket ECS;
    private OutputStream outputStream;
    private InputStream inputStream;
    private boolean running;
    private BlockingQueue<ECSMessage> responseQueue;

    public ECSConnection(KVServer server, String addr, int port, String serverAddr, int serverPort) {
        this.server = server;
        responseQueue = new LinkedBlockingQueue<ECSMessage>();
        try {
            ECS = new Socket(addr, port);
            outputStream = ECS.getOutputStream();
            inputStream = ECS.getInputStream();
            logger.info("Connection between server to ECS established");
            connect(serverAddr, serverPort);
        } catch (IOException e) {
            logger.error("Fail to establish connection: ", e);
        }
        this.start();
    }

    public void connect(String serverAddr, int serverPort) {
        String msg = "CONNECT "+serverAddr+" "+serverPort;
        sendMsg(msg);
    }

    @Override
    public void run() {
        setRunning(true);
        while (isRunning()) {
            try {
                ECSMessage msg = ECSMessage.fromInputStream(inputStream);
                if (msg != null) {
                    logger.debug("ECSConnection: put msg "+msg.getMessageType()+" into responseQueue");
                    responseQueue.put(msg);
                    handleMsg(msg);
                }
            } catch (Exception e) {
//                logger.error("Fail to receive message: ", e); // Ignore this, testing
            }
        }
    }

    public void close() {
        try {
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
        logger.info("ECSConnection: Received messageType: "+msg);
        switch (messageType) {
            case INIT:
                server.setHashValue(msg.getHashValue());
                server.setPrevNodeHashValue(msg.getPrevNodeHashValue());
                server.openServer();
                logger.info("ECSConnection: Keyrange updated: " +  server.getPrevNodeHashValue() + ":" + server.getHashValue());
                success();
                responseQueue.take();
                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");
                break;
            case TRANSFER:
                server.transfer(server.getPrevNodeHashValue(), msg.getRangeTo(), msg.getDestinationServer());
                logger.info("ECSConnection: Initiating transfer of data to "+msg.getDestinationServer());
                responseQueue.take();
                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");

                break;
            case LOCK:
                server.lock();
                responseQueue.take();
                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");

                break;
            case UNLOCK:
                server.unlock();
                responseQueue.take();
                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");

                break;
            case KEYRANGE_SUCCESS:
                break;
            case SETUP_INCOMING:
                handleSetup();
                responseQueue.take();
                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");

                break;
            case CLOSE_CONFIRM:
                break;

            default:
                responseQueue.take();
                logger.debug("ECSConnection: take msg "+msg.getMessageType()+" into responseQueue");

                logger.error("ECSConnection: Received unknown message type: "+ messageType);
        }
    }

    private void handleSetup() {
        server.receiveTransfer();
        String message = "SETUP_SUCCESS";
        sendMsg(message);
    }

    private void sendMsg(String msg) {
        try {
            outputStream.write(msg.getBytes());
            logger.info("ECSConnection: Send Message: "+msg);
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
            ECSMessage response = responseQueue.take();
            logger.debug("ECSConnection: take msg "+response.getMessageType()+" into responseQueue");

        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public ECSMessage requestMetadata() throws IOException {
        String msg = "KEYRANGE";
        sendMsg(msg);
        try {
            ECSMessage response = responseQueue.take();
            logger.debug("ECSConnection: take msg "+response.getMessageType()+" into responseQueue");

            System.out.println(response.getMessageType());
            System.out.println(response.getDetails());
            return response;
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public void success() {
        String msg = "SUCCESS";
        sendMsg(msg);
    }

}
