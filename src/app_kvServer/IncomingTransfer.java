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
    private ServerSocket receivingSocket;
    private Socket sendingSocket;
    private KVServer kvServer;
    private final static Logger logger = Logger.getRootLogger();
    private final static int TRANSFER_PORT = 12345; //Must use this port, and this port must not be used by others
    private static InetAddress address;
    private boolean running = false;
    private OutputStream out;
    private InputStream in;



    IncomingTransfer(KVServer kvServer) {
        this.kvServer = kvServer;
        try {
            address = InetAddress.getByName(KVServer.getBindAddr());
        } catch (UnknownHostException e) {
            throw new RuntimeException(e);
        }
        try {
            receivingSocket = new ServerSocket(TRANSFER_PORT, 50, address);
            logger.info("Incoming transfer socket created");
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        this.start();
    }
    public void run() {
        running = true;
        try {
            sendingSocket = receivingSocket.accept();
            logger.info("Transfer connection established from: "
                    + sendingSocket.getRemoteSocketAddress());
            out = sendingSocket.getOutputStream();
            in = sendingSocket.getInputStream();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
//        while (running) {
            try {
                List<String> receivedData = receiveTransferData();
                kvServer.storeTransferred(receivedData);
            } catch (IOException e) {
                throw new RuntimeException(e);
            } finally {
                closeConnection();
            }
//        }
    }

    public boolean isRunning() {
        return running;
    }

    public void setRunning(boolean running) {
        this.running = running;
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
        running = false;
        try {
            if (sendingSocket != null) sendingSocket.close();
            if (receivingSocket != null) receivingSocket.close();
            if (out != null) out.close();
            if (in != null) in.close();
        } catch (IOException e) {
            logger.warn("Error closing transfer socket", e);
        }
    }
}
