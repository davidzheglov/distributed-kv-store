package app_kvServer;

//import shared.messages.IREPMessage;
//import shared.messages.REPMessage;

import org.apache.log4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

public class CoordinatorConnection extends Thread{
    /*
        root from KVServer
        act as a server waiting for coordinator's connection
        should store coordinator's ip/port
        when there is an update of coordinator, break the connection and reconnect to new coordinator, call for refresh db
        should provide function
        1. recv replication
        2. request for refresh db
     */
    private static Logger logger = Logger.getRootLogger();

    private KVServer kvServer;
    private String coordinatorIP;
    private int coordinatorPort;

    private Socket coordinator;
    private InputStream is;
    private OutputStream os;

    boolean running;

    public CoordinatorConnection(KVServer kvServer, String coordinatorIP, int coordinatorPort) {
        this.kvServer = kvServer;
        this.coordinatorIP = coordinatorIP;
        this.coordinatorPort = coordinatorPort;
        try {
            coordinator = new Socket(coordinatorIP, coordinatorPort);
            is = coordinator.getInputStream();
            os = coordinator.getOutputStream();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
//        this.start();
    }

    public void register(String identity) {
        try {
            os.write(("REGISTER "+identity).getBytes());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        byte[] ack = new byte[1024];
        try {
            is.read(ack); // block here until receiving the REGISTER_SUCCESS
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void run() {
        running = true;
        while(running) {
            List<String> receivedData = null;
            try {
                receivedData = receiveTransferData();
            } catch (Exception e) {
//                logger.error("Connection close during transfer data", e);
                closeConnection();
                break;
            }
            kvServer.storeTransferred(receivedData);
        }
    }

    public Socket getCoordinator() {
        return coordinator;
    }

    //    public void sendMsg(String msg) throws IOException {
//        os.write(msg.getBytes());
//    }

//    public void handleMsg() {
//        running = true;
//        try {
////            REPMessage msg = REPMessage.toREPMessage(is);
////            if(msg.getMessageType() == IREPMessage.Status_REP_Type.REPLICATE) {
////                /* if msgtype is Replicate, replicate */
////                kvServer.putKV(msg.getKey(), msg.getValue());
////            }
//            while(running) {
//                List<String> receivedData = receiveTransferData();
//                kvServer.storeTransferred(receivedData);
//            }
//        } catch (Exception e) {
//            throw new RuntimeException(e);
//        }
//    }

    public void update() throws IOException {
        os.write("UPDATE".getBytes());
        logger.info("Request for update");
    }

    private List<String> receiveTransferData() throws Exception {
        List<String> kvTriples = new ArrayList<>();
        StringBuilder currentTriple = new StringBuilder();
        int data;
        while ((data = is.read()) != 0) {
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
        return kvTriples;
    }

    public void closeConnection() {
        running = false;
        try {
            os.write("CLOSE".getBytes());
            Thread.sleep(50);
            if(coordinator != null) {
                coordinator.close();
            }
            if(is != null) {
                is.close();
            }
            if(os != null) {
                os.close();
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

}
