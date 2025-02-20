package app_kvClient;

import client.KVCommInterface;
import client.KVStore;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;

/**
 * TODO: user interface
 * TODO: log4j
 */
public class KVClient extends Thread implements IKVClient {
    private KVStore kvstore;
    private BufferedReader stdin;

    @Override
    public void newConnection(String hostname, int port) throws Exception{
        // TODO Auto-generated method stub
        kvstore = new KVStore(hostname, port);
        kvstore.connect();
    }

    @Override
    public KVCommInterface getStore(){
        // TODO Auto-generated method stub
        return kvstore;
    }

    public void run() {
        while(true) {
            stdin = new BufferedReader(new InputStreamReader(System.in));
            try {
                String cmdLine = stdin.readLine();
                this.handleCommand(cmdLine);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    /*
        Client action handling, calling methods in KVStore
     */
    private void handleCommand(String cmdLine) {
        String[] msg = cmdLine.split("\\s+");
        String cmd = msg[0];
        if(cmd.equals("connect")) {
            String hostname = msg[1];
            String port = msg[2];
            try {
                newConnection("127.0.0.1", 8080);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        if(cmd.equals("put")) {

        }
    }

    public void handleMsg(String msg) {
        // handle msg
        System.out.println("received");
    }

    public static void main(String[] args) {
        KVClient client = new KVClient();
        client.start();
    }
}
