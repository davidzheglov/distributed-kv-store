package app_kvServer;

import org.apache.log4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class ServerServerCommunication extends Thread{
    private static Logger logger = Logger.getRootLogger();

    private KVServer kvServer;
    private Socket socket;
    private InputStream is;
    private OutputStream os;

    private boolean running;

    private BlockingQueue<ServerMessage> responseQueue = new LinkedBlockingQueue<ServerMessage>();

    // As identifier
    private String ip;
    private int port;

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public String getIp() {
        return ip;
    }

    public void setIp(String ip) {
        this.ip = ip;
    }

    public ServerServerCommunication(KVServer kvServer, Socket socket) {
        this.kvServer = kvServer;
        this.socket = socket;
        try {
            is = socket.getInputStream();
            os = socket.getOutputStream();
            logger.info("New connection established with server: " + socket.getInetAddress());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        this.start();
    }

    @Override
    public void run() {
        running = true;
        while(running) {
            ServerMessage serverMessage;
            try {
                serverMessage = readMsg();
                if (serverMessage == null) {
                    continue;
                }
                logger.info("ServerServerCommunication receives "+serverMessage);
                responseQueue.put(serverMessage);
                handleMsg(serverMessage);
            } catch (Exception e) {
                e.printStackTrace(); // logger message
                close();
            }
        }
    }

    private ServerMessage readMsg() throws IOException {
        byte[] buffer = new byte[1024];
        int len = is.read(buffer);
        if(len == -1) {
            return null;
        }
        String msg = new String(buffer, 0, len);
        String[] msgs = msg.split("\\s+");
        ServerMessage.ServerMessageType msgType = ServerMessage.ServerMessageType.valueOf(msgs[0]);
        ServerMessage ecsMessage = new ServerMessage(msgType);
        if(msgs.length > 1) {
            ecsMessage.setKey(msgs[1]);
        }
        if(msgs.length > 2) {
            ecsMessage.setValue(msgs[2]);
        }
        return ecsMessage;
    }

    public void handleMsg(ServerMessage msg) throws Exception {
        ServerMessage.ServerMessageType msgType = msg.getMsgType();
        switch (msgType) {
            case REPLICATE:
                kvServer.putKV(msg.getKey(), msg.getValue());
                responseQueue.take();
                break;
            case QUERY:
                String value = kvServer.getKV(msg.getKey());
                querySuccess(msg.getKey(), value);
                responseQueue.take();
                break;
            case QUERY_SUCCESS:
                break;
            case KEY_VALUE_UPDATE_NOTIFICATION:
                kvServer.notifyClientsOfKVChange(msg.getKey(), msg.getValue());
            default:
                // logger
                System.out.println("ServerServerCommunication receives unknown message type: " + msgType);
        }
    }

    public void replicate(String key, String value) {
        String msg = "REPLICATE "+key+" "+value;
        sendMsg(msg);
    }

    public ServerMessage query(String key) throws InterruptedException {
        String msg = "QUERY "+key;
        sendMsg(msg);
        return responseQueue.take();
    }

    public void querySuccess(String key, String value) {
        String msg = "QUERY_SUCCESS "+key+" "+value;
        sendMsg(msg);
    }

    public void notifyOfKVChange(String key, String value) {
        ServerMessage msg = new ServerMessage(ServerMessage.ServerMessageType.KEY_VALUE_UPDATE_NOTIFICATION);
        msg.setKey(key);
        if (value == null) {
            msg.setValue("null");
        } else {
            msg.setValue(value);
        }
        sendMsg(msg.toString());
    }

    private void sendMsg(String msg) {
        try {
            os.write(msg.getBytes());
            os.flush();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        logger.info("ServerServerConnection send message: "+msg);
    }

    public void close() {
        running = false;
        try {
            if (is != null) {
                is.close();
            }
            if (os != null) {
                os.close();
            }
            if (socket != null) {
                socket.close();
            }
            logger.info("server to server connection closed");
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

    }

    public static class ServerMessage {
        public enum ServerMessageType {
            REPLICATE,
            QUERY,
            QUERY_SUCCESS,
            KEY_VALUE_UPDATE_NOTIFICATION
        }

        ServerMessageType msgType;
        String key;
        String value;

        public ServerMessage(ServerMessageType msgType) {
            this.msgType = msgType;
        }

        public ServerMessageType getMsgType() {
            return msgType;
        }

        public String getKey() {
            return key;
        }

        public void setKey(String key) {
            this.key = key;
        }

        public String getValue() {
            return value;
        }

        public void setValue(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append(msgType);
            if(key == null) return sb.toString();
            sb.append(' ');
            sb.append(key);
            if(value == null) return sb.toString();
            sb.append(' ');
            sb.append(value);
            return sb.toString();
        }
    }
}
