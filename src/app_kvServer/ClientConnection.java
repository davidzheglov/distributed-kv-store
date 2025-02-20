package app_kvServer;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;

import java.io.IOException;

import org.apache.log4j.*;
import shared.messages.KVMessage;
import shared.messages.KVMessageImpl;


/**
 * Represents a connection end point for a particular client that is
 * connected to the server. This class is responsible for message reception
 * and sending.
 * TODO: log4j
 * TODO: When will there be PUT_ERROR AND DELETE_ERROR situation in HandleMsg() method?
 */
public class ClientConnection implements Runnable {

    private static Logger logger = Logger.getRootLogger();

    private boolean isOpen;

    private Socket clientSocket;
    private KVServer server;
    private InputStream input;
    private OutputStream output;

    /**
     * Constructs a new CientConnection object for a given TCP socket.
     * @param clientSocket the Socket object for the client connection.
     */
    public ClientConnection(Socket clientSocket, KVServer server) {
        this.clientSocket = clientSocket;
        this.isOpen = true;
        this.server = server;
    }

    /**
     * Initializes and starts the client connection.
     * Loops until the connection is closed or aborted by the client.
     */
    public void run() {
        try {
            output = clientSocket.getOutputStream();
            input = clientSocket.getInputStream();
            while(isOpen) { // when to close the connection?
                try {
                    handleMsg();
                    /* connection either terminated by the client or lost due to
                     * network problems*/
                } catch (Exception ioe) {
                    logger.error("Error! Connection lost!");
                    isOpen = false;
                }
            }

        } catch (IOException ioe) {
            logger.error("Error! Connection could not be established!", ioe);
        } finally {
            try {
                if (clientSocket != null) {
                    input.close();
                    output.close();
                    clientSocket.close();
                }
            } catch (IOException ioe) {
                logger.error("Error! Unable to tear down connection!", ioe);
            }
        }
    }

    /**
     * Method sends a TextMessage using this socket.
     * @param msg the message that is to be sent.
     * @throws IOException some I/O error regarding the output stream
     */
    public void sendMessage(String msg) throws IOException {
        output.write(msg.getBytes());
        output.flush();
        logger.info("SEND \t<"
                + clientSocket.getInetAddress().getHostAddress() + ":"
                + clientSocket.getPort() + ">: '"
                + msg +"'");
    }

    /**
     * Closing the session, called by KVServer
     */
    public void sessionClose() {
        isOpen = false;
    }
    /**
     * Handling messages from the client, sending back the status accordingly
     * @throws Exception conversion of input stream to KVMessage
     */
    public void handleMsg() throws Exception {
        KVMessage msg = KVMessageImpl.toKVMessage(input);
        KVMessage.StatusType cmd = msg.getStatus();
        String msgKey = msg.getKey();
        String msgValue = msg.getValue();
        String returnMsg = null;
        if(cmd == KVMessage.StatusType.GET) {
            String value = server.getKV(msgKey);
            if(value != null) {
                returnMsg = "GET_SUCCESS "+msgKey+" "+value;
            }
            else {
                returnMsg = "GET_ERROR";
            }
        }
        else if(cmd.equals(KVMessage.StatusType.PUT)) {
            try {
                if ((server.getKV(msgKey) == null)) {
                    returnMsg = "PUT_SUCCESS "+msgKey+" "+msgValue;
                } else if (!msgValue.equals("null")) {
                    returnMsg = "PUT_UPDATE "+msgKey+" "+msgValue;
                } else {
                    returnMsg = "DELETE_SUCCESS "+msgKey+" "+msgValue;
                }
                server.putKV(msgKey, msgValue);
            } catch (Exception e) {
                if(msgValue.equals("null")) {
                    returnMsg = "DELETE_ERROR";
                }
                else {
                    returnMsg = "PUT_ERROR";
                }
            }
        }
        if(returnMsg != null) {
            sendMessage(returnMsg);
        }
    }
}

