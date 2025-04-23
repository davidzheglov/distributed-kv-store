package app_kvServer;

import org.apache.log4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;

public class ServerConnection {
    private OutputStream out;
    private InputStream in;
    private final static Logger logger = Logger.getRootLogger();
    private Socket clientSocket; // for sending
    private KVServer kvServer; // this is the server that this connection belongs to = this server will receive data
    private boolean running = true;
    private String host;
    private int port;


    ServerConnection(KVServer kvServer, String host, int port) {
        try {
            this.host = host;
            this.port = port;
            this.clientSocket = new Socket(host, port);
            logger.info("Connection to receiver established: "+host);
        } catch (IOException e) {
            logger.error("Connection to receiver failed!");
        }
        this.kvServer = kvServer;
        try {
            out = clientSocket.getOutputStream();
            in = clientSocket.getInputStream();
        }
        catch (Exception e) {
            logger.error(e);
        }
        register();
//        this.start();
    }
    public void waitForAck() {
        try {
            in.read(); // Block until the receiver close the connection
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

//    @Override
//    public void run() {
//        try {
//            in.read(); // block until the input stream closed
//        } catch (IOException e) {
//        }
//        while (running) {
//            byte[] ack = new byte[3];
//            int bytesRead = 0;
//            try {
//                bytesRead = in.read(ack);
//            } catch (IOException e) {
//                throw new RuntimeException(e);
//            }
//            if (bytesRead != 3 || !"ACK".equals(new String(ack))) {
//                try {
//                    throw new IOException("Transfer acknowledgement failed");
//                } catch (IOException e) {
//                    throw new RuntimeException(e);
//                }
//            } else if ("ACK".equals(new String(ack))) {
//                running = false;
//            }
//        }
//        closeConnection();
//    }

    public void closeConnection() {
        running = false;
        try {
            if (out != null) {
                out.close(); // Closes output stream
            }
            if (in != null) {
                in.close();  // Closes input stream
            }
            if (clientSocket != null) {
                clientSocket.close(); // Closes socket
            }
        } catch (IOException e) {
            logger.error("Error closing connection to " + host + ":" + port, e);
        } finally {
            out = null;
            in = null;
            clientSocket = null;
        }
    }

    public int getPort() {
        return port;
    }

    public String getHost() {
        return host;
    }

    public KVServer getKvServer() {
        return kvServer;
    }

    public void register() {
        try {
            out.write("REGISTER transfer".getBytes());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        byte[] ack = new byte[1024];
        try {
            in.read(ack); // block here until receiving the REGISTER_SUCCESS
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public void sendValue(String kvTriple) {
        try {
            out.write(kvTriple.getBytes());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

    }
}
