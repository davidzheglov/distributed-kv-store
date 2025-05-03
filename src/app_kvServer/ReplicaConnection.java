package app_kvServer;

//import shared.messages.IREPMessage;
//import shared.messages.REPMessage;

import org.apache.log4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.List;

public class ReplicaConnection extends Thread{
    /*
        root from KVServer
        act as a server waiting for replicas' connection
        require function include:
        1. replication (pass Cli's put to replicas)
        2. send whole kvpair for coordinator to replicas when recv replicas request of refreshing db
    */
    private static Logger logger = Logger.getRootLogger();

    private KVServer kvServer;
    private Socket replica;
    private String rangeFrom;
    private String rangeTo;

    private boolean running;

    private InputStream is;
    private OutputStream os;

    public ReplicaConnection(KVServer kvServer, Socket replica, String rangeFrom, String rangeTo) {
        this.kvServer = kvServer;
        this.replica = replica;
        this.rangeFrom = rangeFrom;
        this.rangeTo = rangeTo;

        this.start();
    }

    public Socket getReplica() {
        return replica;
    }

    public String getRangeTo() {
        return rangeTo;
    }

    public String getRangeFrom() {
        return rangeFrom;
    }

    @Override
    public void run() {
        try {
            is = replica.getInputStream();
            os = replica.getOutputStream();
            logger.info("New connection established with replica server: " + replica.getInetAddress());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        running = true;
        while(running) {
            byte[] bytes = new byte[1024];
            int len = 0;
            try {
                len = is.read(bytes);
            } catch (IOException e) {
//                logger.error("Connection close during reading data", e);
                closeConnection();
            }
            if(len == -1) {
                continue;
            }
            String tmp = new String(bytes, 0, len);
            if(tmp.equals("UPDATE")) {
                try {
                    sendAllKVinRange();
                } catch (IOException e) {
//                    logger.error("Connection close during transfer data", e);
                    closeConnection();
                }
            }
            else if(tmp.equals("CLOSE")) {
                closeConnection();
            }
        }
    }

    public void sendMsg(String msg) throws IOException {
        os.write(msg.getBytes());
    }

//    public void handleMsg() {
//        try {
//
//        } catch (Exception e) {
//            throw new RuntimeException(e);
//        }
//    }


    public void replication(String key, String value) throws IOException {
        String msg = "REPLICATE,"+key+","+value+";\0"; // dummy should be hashValue, but not used in M3 temporarily
        sendMsg(msg);
    }

    public void sendAllKVinRange() throws IOException {
        DatabaseDriver dbDriver = kvServer.getDbDriver();
        List<String> kvTriples = dbDriver.findKeyWithHash(rangeFrom, rangeTo);
        for (String kvTriple : kvTriples) {
            sendMsg(kvTriple);
        }
        sendMsg("\0");
    }

    public void closeConnection() {
        running = false;
        try {
            if(replica != null) {
                replica.close();
            }
            if(is != null) {
                is.close();
            }
            if(os != null) {
                os.close();
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
