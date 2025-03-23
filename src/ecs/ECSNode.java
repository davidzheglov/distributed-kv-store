package ecs;

import app_kvECS.ECSClient;
import org.apache.log4j.Logger;
import shared.HashHelper;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.Socket;

public class ECSNode extends Thread implements IECSNode {
    private ECSClient ECS;
    private static Logger logger = Logger.getRootLogger();
    private Socket server;
    private InputStream is;
    private OutputStream os;
    private Boolean running;
    private String hashValue;
    private String nextNodeHashValue; // the range of ECSNode covers, default is itself - 1, ie the whole ring

    public ECSNode(Socket server) {
        this.server = server;
        try {
            is = server.getInputStream();
            os = server.getOutputStream();
        } catch (IOException e) {
            logger.error("Fail to obtain i/o stream with the server: ", e);
        }
        hashValue = HashHelper.toMD5Hash(getNodeName());
        setNextNodeHashValue(hashValue);
    }

    @Override
    public String getNodeName() {
        return getNodeHost() + " " + getNodePort();
    }

    @Override
    public String getNodeHost() {
        return server.getInetAddress().toString();
    }

    @Override
    public int getNodePort() {
        return server.getPort();
    }

    // Metadata?
    /*
        Each server knows well about its metadata, update by ECS each time doing add/remove node.
     */
    @Override
    public String[] getNodeHashRange() {
        String[] hashRange = new String[2];
        hashRange[0] = getNodeHashVal();
        hashRange[1] = getNextNodeHashValue();
        return hashRange;
    }

    public String getNodeHashVal() {
        return hashValue;
    }


    public String getNextNodeHashValue() {
        return nextNodeHashValue;
    }

    public void setNextNodeHashValue(String nextNodeHashValue) {
        this.nextNodeHashValue = new BigInteger(nextNodeHashValue).subtract(BigInteger.ONE).toString(); // Didnt check the actual length the BigInteger will do, it could lead to some conversion issue
    }

    @Override
    public int compareTo(IECSNode o) {
        return new BigInteger(getNodeHashVal()).compareTo(new BigInteger(o.getNodeHashVal()));
    }

    @Override
    public void run() {
        running = true;
        while(running) {
            String msg = readMsg(); // receive msg from server
            if(msg != null) {
                handleMsg(msg);
            }
        }
    }

    public void close() throws IOException {
        running = false;
        is.close();
        os.close();
    }

    private String readMsg() {
        byte[] buffer = new byte[1024];
        int len = 0;
        try {
            len = is.read(buffer);
        } catch (IOException e) {
            logger.error("Fail to receive message: ", e);
            return null;
        }
        if(len == 0) {
            return null;
        }
        String msg = new String(buffer, 0, len);
        return msg;
    }

    // TODO: A protocol(format) must be developed -- serverMessage, have to be discussed later
    // temporary handle message method, details have to be refined, according the msg's content
    private void handleMsg(String msg) {
        // ask for responsible server
    }

    // temporary send message method, details have to be refined
    public String sendMsg(String msg) {
        try {
            os.write(msg.getBytes());
        } catch (IOException e) {
            logger.error("Fail to send message: ", e);
            return null;
        }
        String reply = readMsg();
        return reply;
    }

}
