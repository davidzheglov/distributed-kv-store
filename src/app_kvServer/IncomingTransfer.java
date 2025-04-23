package app_kvServer;

import org.apache.log4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

public class IncomingTransfer extends Thread implements Runnable {
//    private ServerSocket receivingSocket;
//    private Socket sendingSocket;
    private Socket socket;
    private KVServer kvServer;
    private final static Logger logger = Logger.getRootLogger();
//    private final static int TRANSFER_PORT = 12345; //Must use this port, and this port must not be used by others
//    private static InetAddress address;
//    private boolean running = false;
    private OutputStream out;
    private InputStream in;



    IncomingTransfer(KVServer kvServer, Socket socket) {
        this.kvServer = kvServer;
        this.socket = socket;
        this.start();
    }
    public void run() {
        try {
            out = socket.getOutputStream();
            in = socket.getInputStream();
            logger.info("New connection established with transfer server: " + socket.getInetAddress());
        } catch (IOException e) {
            logger.error("Connection to transfer server failed!");
        }
        try {
            List<String> receivedData = receiveTransferData();
            kvServer.storeTransferred(receivedData);
        } catch (IOException e) {
            throw new RuntimeException(e);
        } finally {
            closeConnection();
        }
    }

    private List<String> receiveTransferData() throws IOException {
        List<String> kvTriples = new ArrayList<>();
        StringBuilder currentTriple = new StringBuilder();
        int data;

        try {
            while ((data = in.read()) != 0) {
                char c = (char) data;
                // Check for triple delimiter
                if (c == ';') {
                    kvTriples.add(currentTriple.toString());
                    currentTriple = new StringBuilder();
                } else {
                    currentTriple.append(c);
                }

                // Size limit protection
                if (currentTriple.length() > 10_000) {
                    throw new IOException("Triple size exceeds limit");
                }
            }
            // Send acknowledgement
            out.write("\0".getBytes());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return kvTriples;
    }
    private void closeConnection() {
        try {
            if (out != null) out.close();
            if (in != null) in.close();
        } catch (IOException e) {
            logger.warn("Error closing transfer socket", e);
        }
    }
}
