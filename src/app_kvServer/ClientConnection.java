package app_kvServer;

import org.apache.log4j.Logger;
import shared.ServerNodes.ServerNode;
import shared.messages.KVMessage;
import shared.messages.KVMessageImpl;

import java.io.*;
import java.net.Socket;
import java.util.Objects;

public class ClientConnection implements Runnable, Serializable {
    private static int KEYMAXBYTES = 20; // 20B
    private static int VALUEMAXBYTES = 120 * 1024; //120kB
    private static Logger logger = Logger.getRootLogger();
    private OutputStream outputStream;
    private InputStream inputStream;
    private Socket clientSocket;
    private KVServer kvServer;
    private boolean running;

    public ClientConnection(Socket clientSocket, KVServer kvServer) {
        this.clientSocket = clientSocket;
        this.kvServer = kvServer;
        this.running = true;
    }

    @Override
    public void run() {
        try {
            outputStream = clientSocket.getOutputStream();
            inputStream = clientSocket.getInputStream();
            logger.info("New connection established with client: " + clientSocket.getInetAddress());
            while (isRunning()) {
                try {
                    KVMessage message = KVMessageImpl.toKVMessage(inputStream);
                    if(message != null) {
                        logger.info("Received a new message: " + message);
                        KVMessage response = processMessage(message);
                        logger.info("Write reponse to client: "+ response);
                        outputStream.write(response.toString().getBytes());
                    }
                } catch (IOException e) {
                    logger.error("Error in reading a new message: ", e);
                    setRunning(false);
                }
            }
        } catch (IOException e) {
            logger.error("Error while establishing connection: ", e);
        } finally {
            tearDownConnection();
        }
    }

    public void setRunning(boolean run) {
        this.running = run;
    }

    public boolean isRunning() {
        return this.running;
    }

    private Boolean checkKeyValid(String key) {
        return key.getBytes().length < KEYMAXBYTES;
    }

    private Boolean checkValueValid(String value) {
        return value.getBytes().length < VALUEMAXBYTES;
    }

    public KVMessage processMessage(KVMessage message) {
        String key = message.getKey();
        String value = message.getValue();
        if (!kvServer.isServerOpened())
        {
            return new KVMessageImpl(KVMessage.StatusType.SERVER_STOPPED, "Server is not opened");
        }
        switch (message.getStatus()) {
            case GET:
                try {
//                    logger.info("Received a GET message: " + message.getStatus());
                    if(!checkKeyValid(key)) {
                        return new KVMessageImpl(KVMessage.StatusType.FAILED, "Key size exceed limit: 20 Bytes");
                    }
                    if (!(kvServer.isInReadRange(key)))
                    {
                        return new KVMessageImpl(KVMessage.StatusType.SERVER_NOT_RESPONSIBLE);
                    }
                    String valueStored = kvServer.getKV(key);
                    if (valueStored != null) {
                        return new KVMessageImpl(KVMessage.StatusType.GET_SUCCESS, key, valueStored);
                    } else {
                        KVServer.Vnode vnode = kvServer.findResponsibleNode(key);
                        ServerNode node = kvServer.getPreviousNode(vnode.getHashValue());
                        for (int i = 0; i < 2; i++) {
                            String nodeIP = node.getHost();
                            int nodePort = node.getPort();
                            if(!(Objects.equals(nodeIP, kvServer.getIp()) && nodePort == kvServer.getPort())) {
                                ServerServerCommunication.ServerMessage response = kvServer.findServerWithIPandPort(nodeIP, nodePort).query(key);
                                String responseValue = response.getValue();
                                if(!responseValue.equals("null")) {
                                    kvServer.putKV(key, responseValue);
                                    return new KVMessageImpl(KVMessage.StatusType.GET_SUCCESS, key, responseValue);
                                }
                            }
                            node = kvServer.getPreviousNode(node.getHashRange()[1]);
                        }
                        return new KVMessageImpl(KVMessage.StatusType.GET_ERROR, key);
                    }
                } catch (Exception e) {
                    logger.error("Error while processing GET request: ", e);
                    return new KVMessageImpl(KVMessage.StatusType.GET_ERROR, message.getKey());
                }

            case PUT:
//                logger.info("Received a PUT message: " + message.getStatus());
                if (kvServer.isServerWriteLock())
                {
                    return new KVMessageImpl(KVMessage.StatusType.SERVER_WRITE_LOCK, "Server is locked for write requests");
                }
                if(!checkKeyValid(key)) {
                    return new KVMessageImpl(KVMessage.StatusType.FAILED, "Key size exceed limit: 20 Bytes");
                }
                if(!checkValueValid(value)) {
                    return new KVMessageImpl(KVMessage.StatusType.FAILED, "Value size exceed limit: 120 kBytes");
                }
                if (!(kvServer.isInWriteRange(key)))
                {
                    return new KVMessageImpl(KVMessage.StatusType.SERVER_NOT_RESPONSIBLE);
                }
                boolean keyExists = kvServer.inStorage(key); // Check if the key already exists
                if(!keyExists) {
                    KVServer.Vnode vnode = kvServer.findResponsibleNode(key);
                    ServerNode node = kvServer.getPreviousNode(vnode.getHashValue());
                    for (int i = 0; i < 2; i++) {
                        String nodeIP = node.getHost();
                        int nodePort = node.getPort();
                        if(!(Objects.equals(nodeIP, kvServer.getIp()) && nodePort == kvServer.getPort())) {
                            ServerServerCommunication.ServerMessage response = null;
                            try {
                                response = kvServer.findServerWithIPandPort(nodeIP, nodePort).query(key);
                            } catch (InterruptedException e) {
                                throw new RuntimeException(e);
                            }
                            String responseValue = response.getValue();
                            if(!responseValue.equals("null")) {
                                try {
                                    kvServer.putKV(key, responseValue);
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                                keyExists = true;
                                break;
                            }
                        }
                        node = kvServer.getPreviousNode(node.getHashRange()[1]);
                    }
                }
                if (!value.equalsIgnoreCase("null")) {
                    // Handle PUT or UPDATE
                    try {
                        if(kvServer.putKV(key, value)){ // Insert or update the key-value pair
                            KVServer.Vnode vnode = kvServer.findResponsibleNode(key);
                            ServerNode node = kvServer.getNextNode(vnode.getHashValue());
                            for (int i = 0; i < 2; i++) {
                                String nodeIP = node.getHost();
                                int nodePort = node.getPort();
                                if(!(Objects.equals(nodeIP, kvServer.getIp()) && nodePort == kvServer.getPort())) {
                                    kvServer.findServerWithIPandPort(nodeIP, nodePort).replicate(key, value);
                                }
                                node = kvServer.getNextNode(node.getHashRange()[1]);
                            }
                            if (keyExists) {
                                // Key already existed, so this is an update
                                // Notify other clients connected to this server of the update (for subscription purposes)
                                kvServer.notifyOtherClientsOfKVChange(this, key, value);
                                // Notify servers of the update so that they can inform their connected clients of the update
                                kvServer.notifyServersOfKVChange(key, value);
                                return new KVMessageImpl(KVMessage.StatusType.PUT_UPDATE, key, value);
                            } else {
                                // Key did not exist, so this is a new insertion
                                return new KVMessageImpl(KVMessage.StatusType.PUT_SUCCESS, key, value);
                            }
                        }
                        else {
                            return new KVMessageImpl(KVMessage.StatusType.PUT_ERROR, key, value);
                        }
                    } catch (Exception e) {
                        logger.error("Error while processing PUT request: ", e);
                        return new KVMessageImpl(KVMessage.StatusType.PUT_ERROR, message.getKey(), message.getValue());
                    }
                } else {
                    // Handle DELETE
                    try {
                        if(kvServer.putKV(key, "null")) {
                            KVServer.Vnode vnode = kvServer.findResponsibleNode(key);
                            ServerNode node = kvServer.getNextNode(vnode.getHashValue());
                            for (int i = 0; i < 2; i++) {
                                String nodeIP = node.getHost();
                                int nodePort = node.getPort();
                                if(!(Objects.equals(nodeIP, kvServer.getIp()) && nodePort == kvServer.getPort())) {
                                    kvServer.findServerWithIPandPort(nodeIP, nodePort).replicate(key, "null");
                                }
                                node = kvServer.getNextNode(node.getHashRange()[1]);
                            }
                            kvServer.notifyOtherClientsOfKVChange(this, key, null);
                            // Notify servers of the update so that they can inform their connected clients of the update
                            kvServer.notifyServersOfKVChange(key, null);
                            return new KVMessageImpl(KVMessage.StatusType.DELETE_SUCCESS, key);
                        }
                        else {
                            return new KVMessageImpl(KVMessage.StatusType.DELETE_ERROR, key);
                        }
                    } catch (Exception e) {
                        logger.error("Error while processing DELETE request: ", e);
                        return new KVMessageImpl(KVMessage.StatusType.DELETE_ERROR, key);
                    }
                }
            case KEYRANGE:
                String metadata_string = kvServer.getWriteMetadataAsString();
                return new KVMessageImpl(KVMessage.StatusType.KEYRANGE_SUCCESS, metadata_string);
            case KEYRANGE_READ:
                String read_metadata_string = kvServer.getReadMetadataAsString();
                return new KVMessageImpl(KVMessage.StatusType.KEYRANGE_SUCCESS, read_metadata_string);
            case KEY_EXIST_CHECK:
                try {
//                    logger.info("Received a GET message: " + message.getStatus());
                    if(!checkKeyValid(key)) {
                        return new KVMessageImpl(KVMessage.StatusType.FAILED, "Key size exceed limit: 20 Bytes");
                    }
                    if (!(kvServer.isInReadRange(key)))
                    {
                        return new KVMessageImpl(KVMessage.StatusType.SERVER_NOT_RESPONSIBLE);
                    }
                    String valueStored = kvServer.getKV(key);
                    if (valueStored != null) {
                        return new KVMessageImpl(KVMessage.StatusType.KEY_EXISTS);
                    } else {
                        KVServer.Vnode vnode = kvServer.findResponsibleNode(key);
                        ServerNode node = kvServer.getNextNode(vnode.getHashValue());
                        for (int i = 0; i < 2; i++) {
                            String nodeIP = node.getHost();
                            int nodePort = node.getPort();
                            if(!(Objects.equals(nodeIP, kvServer.getIp()) && nodePort == kvServer.getPort())) {
                                ServerServerCommunication.ServerMessage response = kvServer.findServerWithIPandPort(nodeIP, nodePort).query(key);
                                String responseValue = response.getValue();
                                if(responseValue != null) {
                                    kvServer.putKV(key, responseValue);
                                }
                            }
                            node = kvServer.getNextNode(node.getHashRange()[0]);
                        }
                        return new KVMessageImpl(KVMessage.StatusType.KEY_DOES_NOT_EXIST);
                    }
                } catch (Exception e) {
                    logger.error("Error while processing KEY_EXIST_CHECK request: ", e);
                    return new KVMessageImpl(KVMessage.StatusType.KEY_EXIST_CHECK_ERROR, message.getKey());
                }
            default:
                logger.error("Received an unknown message status: " + message.getStatus());
                return new KVMessageImpl(KVMessage.StatusType.FAILED, message.getKey(), "Unknown status");
        }
    }

    public void notifyClientOfKVChange(String key, String value) {
        KVMessage notificationMessage;
        if (value == null) {
            notificationMessage = getKVChangeNotificationMessage(key, "null");
        } else {
            notificationMessage = getKVChangeNotificationMessage(key, value);
        }
        try {
            outputStream.write(notificationMessage.toString().getBytes());
        } catch (IOException e) {
            logger.error("Error trying to notify client of KV change", e);
        }
    }

    private KVMessage getKVChangeNotificationMessage(String key, String value) {
        return new KVMessageImpl(KVMessage.StatusType.SUBSCRIBE_RESPONSE, key, value);
    }

    private void tearDownConnection() {
        try {
            if (inputStream != null) inputStream.close();
            if (outputStream != null) outputStream.close();
            if (clientSocket != null) clientSocket.close();
            logger.info("Connection closed for client: " + clientSocket.getInetAddress());
        } catch (IOException e) {
            logger.error("Error while closing connection: ", e);
        }
    }
}


