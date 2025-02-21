package app_kvClient;

import client.KVCommInterface;
import client.KVStore;
import logger.LogSetup;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import shared.messages.KVMessage;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;

/**
 * TODO: PUT and GET STATUS messages
 *
 */
public class KVClient extends Thread implements IKVClient {
    private static Logger logger = Logger.getLogger(KVClient.class);
    private KVStore kvstore;
    private BufferedReader stdin;
    private boolean stop = false;
    // a boolean to control the main loop of the application
    private static final String PROMPT = "KVClient> ";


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
        while(!stop) {
            stdin = new BufferedReader(new InputStreamReader(System.in));
            System.out.print(PROMPT);
            try {
                String cmdLine = stdin.readLine();
                this.handleCommand(cmdLine);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    /*
        Client action handling, calling methods in KVStore
     */
    private void handleCommand(String cmdLine) throws Exception {
        String[] msg = cmdLine.split("\\s+");
        //String cmd = msg[0];
        if(msg[0].equals("connect")) {
            if (msg.length == 3) {
                String hostname = msg[1];
                int port = Integer.parseInt(msg[2]);
                try {
                    newConnection(hostname, port);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            } else {
                System.out.println(PROMPT + "The proper use of connect command is connect <hostname> <port>");
            }
        } else if (msg[0].equals("disconnect")) {
            if (kvstore != null) {kvstore.disconnect();}
        } else if (msg[0].equals("quit")) {
            stop = true;
            if (kvstore != null) {kvstore.disconnect();}
            System.out.println(PROMPT + "Goodbye!");

        } else if (msg[0].equals("put")) {
            if (kvstore == null) {
                System.out.println("No connection is made yet!");
            } else if (msg.length == 3) {
                String key = msg[1];
                String value = msg[2];
                KVMessage serverMsg = kvstore.put(key, value);
                System.out.println(PROMPT + serverMsg.getStatus() + " " + serverMsg.getKey() + " " + serverMsg.getValue());
            } else {
                System.out.println(PROMPT + "The proper use of put is put <key> <value>");
            }

        } else if (msg[0].equals("get")) {
            if (kvstore == null) {
                System.out.println("No connection is made yet!");
            } else if (msg.length == 2) {
                String key = msg[1];
                KVMessage serverMsg = kvstore.get(key);
                System.out.println(PROMPT + serverMsg.getStatus() + " " + serverMsg.getValue());
            } else {
                System.out.println(PROMPT + "The proper use of get is get <key>");
            }
        } else if (msg[0].equals("help")) {
            printHelp();
        } else if (msg[0].equals("logLevel")) {
            if(msg.length == 2) {
                String level = setLevel(msg[1]); //implement!!!
                if(level.equals(LogSetup.UNKNOWN_LEVEL)) {
                    printError("No valid log level!");
                    printPossibleLogLevels();
                } else {
                    System.out.println(PROMPT +
                            "Log level changed to level " + level);
                }
            } else {
                printError("Invalid number of parameters!");
            }

        } else {
            printError("Unknown command");
            printHelp();
        }
    }


    public void printHelp() {
        StringBuilder sb = new StringBuilder();
        sb.append(PROMPT).append("KV CLIENT HELP (Usage):\n");
        sb.append(PROMPT);
        sb.append("::::::::::::::::::::::::::::::::");
        sb.append("::::::::::::::::::::::::::::::::\n");
        sb.append(PROMPT).append("connect <host> <port>");
        sb.append("\t establishes a connection to a server\n");
        sb.append(PROMPT).append("put <key> <value>");
        sb.append("\t\t sends a key-value message to the server \n");
        sb.append(PROMPT).append("get <key>");
        sb.append("\t\t gets a value from the server \n");
        sb.append(PROMPT).append("disconnect");
        sb.append("\t\t\t disconnects from the server \n");

        sb.append(PROMPT).append("logLevel");
        sb.append("\t\t\t changes the logLevel \n");
        sb.append(PROMPT).append("\t\t\t\t ");
        sb.append("ALL | DEBUG | INFO | WARN | ERROR | FATAL | OFF \n");

        sb.append(PROMPT).append("quit ");
        sb.append("\t\t\t exits the program");
        System.out.println(sb.toString());
    }

    private void printError(String error){
        System.out.println(PROMPT + "Error! " +  error);
    }

    private String setLevel(String levelString) {

        if(levelString.equals(Level.ALL.toString())) {
            logger.setLevel(Level.ALL);
            return Level.ALL.toString();
        } else if(levelString.equals(Level.DEBUG.toString())) {
            logger.setLevel(Level.DEBUG);
            return Level.DEBUG.toString();
        } else if(levelString.equals(Level.INFO.toString())) {
            logger.setLevel(Level.INFO);
            return Level.INFO.toString();
        } else if(levelString.equals(Level.WARN.toString())) {
            logger.setLevel(Level.WARN);
            return Level.WARN.toString();
        } else if(levelString.equals(Level.ERROR.toString())) {
            logger.setLevel(Level.ERROR);
            return Level.ERROR.toString();
        } else if(levelString.equals(Level.FATAL.toString())) {
            logger.setLevel(Level.FATAL);
            return Level.FATAL.toString();
        } else if(levelString.equals(Level.OFF.toString())) {
            logger.setLevel(Level.OFF);
            return Level.OFF.toString();
        } else {
            return LogSetup.UNKNOWN_LEVEL;
        }
    }
    private void printPossibleLogLevels() {
        System.out.println(PROMPT
                + "Possible log levels are:");
        System.out.println(PROMPT
                + "ALL | DEBUG | INFO | WARN | ERROR | FATAL | OFF");
    }

    public static void main(String[] args) {
        KVClient client = new KVClient();
        client.start();
    }
}
