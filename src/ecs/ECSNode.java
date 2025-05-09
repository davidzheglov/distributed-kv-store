package ecs;

import app_kvECS.ECSClient;
import app_kvServer.ECSServerConnection;
import org.apache.log4j.Logger;
import shared.HashHelper;
import shared.messages.ECSMessage;
import shared.messages.IECSMessage;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.Socket;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
// comment
public class ECSNode implements IECSNode {
    private static Logger logger = Logger.getRootLogger();

    ECSServerConnection serverConnection;
    private String nodeHost;
    private int nodePort;
    private int VnodeNum;

    private String hashValue;
    private String prevNodeHashValue; // the range of ECSNode covers, default is itself - 1, ie the whole ring

    private IECSMessage.Status_ECS_Type response;

    public ECSNode(ECSServerConnection serverConnection, String nodeHost, int nodePort, int VnodeNum) {
        this.serverConnection = serverConnection;
        this.nodeHost = nodeHost;
        this.nodePort = nodePort;
        this.VnodeNum = VnodeNum;
        hashValue = HashHelper.toMD5Hash(getNodeName());
        setPrevNodeHashValue(hashValue);
    }

    @Override
    public String getNodeName() {
        return getNodeHost() + " " + getNodePort() + " " + getVnodeNum();
    }

    @Override
    public String getNodeHost() {
        return nodeHost;
    }

    @Override
    public int getNodePort() {
        return nodePort;
    }

    public int getVnodeNum() {
        return VnodeNum;
    }

    @Override
    public String[] getNodeHashRange() {
        String[] hashRange = new String[2];
        hashRange[0] = getPrevNodeHashValue();
        hashRange[1] = getNodeHashVal();
        return hashRange;
    }

    public String getNodeHashVal() {
        return hashValue;
    }


    public String getPrevNodeHashValue() {
        return prevNodeHashValue;
    }

    public void setPrevNodeHashValue(String prevNodeHashValue) {
        String result = new BigInteger(prevNodeHashValue, 16).add(BigInteger.ONE).toString(16);
        while(result.length() < 32) {
            result = "0" + result;
        }
        this.prevNodeHashValue = result;
    }

    @Override
    public int compareTo(IECSNode o) {
        return new BigInteger(getNodeHashVal(), 16).compareTo(new BigInteger(o.getNodeHashVal(), 16));
    }

    public void init() {
        serverConnection.init(hashValue, prevNodeHashValue, VnodeNum);
    }

    public void transfer(String rangeFrom, String rangeTo, String dest) {
        serverConnection.transfer(rangeFrom, rangeTo, dest);
    }

    public void lock() {
        serverConnection.lock();
    }

    public void unlock() {
        serverConnection.unlock();
    }
}
