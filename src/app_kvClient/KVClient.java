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
import java.net.UnknownHostException;

public class KVClient implements IKVClient {

    private static Logger logger = Logger.getRootLogger();
    private static final String PROMPT = "KVClient> ";
    private BufferedReader stdin;
    // stdin: A BufferedReader to read input from the user.
    private KVStore kvStore = null;
    // an instance of the kvStore
    private boolean stop = false;
    // a boolean to control the main loop of the application

    private String hostname;
    private int port;

    public void run() { // this is started in main
        while (!stop) { // while stop is false, the run is running
            stdin = new BufferedReader(new InputStreamReader(System.in)); // we create a new instance of stdin
            System.out.print(PROMPT); // we print "KVClient>"

            try {
                String cmdLine = stdin.readLine();
                this.handleCommand(cmdLine);
            } catch (IOException e) {
                stop = true;
                logger.fatal("CLI does not respond - Application terminated ", e);
            }
        }
    }

    private void handleCommand(String cmdLine) {
        String[] tokens = cmdLine.split("\\s+");

        if (tokens[0].equals("quit")) {
            stop = true;
            disconnect();
            System.out.println(PROMPT + "Application exit!");

        } else if (tokens[0].equals("connect")) {
            if (tokens.length == 3) {
                try {
                    hostname = tokens[1];
                    port = Integer.parseInt(tokens[2]);
                    newConnection(hostname, port);
                } catch (NumberFormatException nfe) {
                    printError("No valid address. Port must be a positive integer!");
                    logger.info("Unable to parse argument <port>", nfe);
                } catch (UnknownHostException e) {
                    printError("Unknown Host!");
                    logger.info("Unknown Host!", e);
                } catch (IOException e) {
                    printError("Could not establish connection!");
                    logger.warn("Could not establish connection!", e);
                }
            } else {
                printError("Invalid number of parameters!");
            }

        } else if (tokens[0].equals("put")) {
            if (tokens.length == 3) {
                if (kvStore != null && kvStore.isRunning()) {
                    try {
                        KVMessage response = kvStore.put(tokens[1], tokens[2]);
                        System.out.println(PROMPT + "Server response: " + response.getStatus() + " - " + response.getValue());
                    } catch (IOException e) {
                        printError("Unable to put KV entry: " + e.getMessage());
                    }
                } else {
                    printError("Not connected!");
                }
            } else {
                printError("Invalid number of parameters! Usage: put <key> <value>");
            }

        } else if (tokens[0].equals("get")) {
            if (tokens.length == 2) {
                if (kvStore != null && kvStore.isRunning()) {
                    try {
                        KVMessage response = kvStore.get(tokens[1]);
                        System.out.println(PROMPT + "Server response: " + response.getStatus() + " - " + response.getValue());
                    } catch (IOException e) {
                        printError("Unable to retrieve KV entry: " + e.getMessage());
                    }
                } else {
                    printError("Not connected!");
                }
            } else {
                printError("Invalid number of parameters! Usage: get <key>");
            }

        } else if (tokens[0].equals("disconnect")) {
            disconnect();

        } else if (tokens[0].equals("logLevel")) {
            if (tokens.length == 2) {
                String level = setLevel(tokens[1]);
                if (level.equals(LogSetup.UNKNOWN_LEVEL)) {
                    printError("No valid log level!");
                    printPossibleLogLevels();
                } else {
                    System.out.println(PROMPT + "Log level changed to level " + level);
                }
            } else {
                printError("Invalid number of parameters!");
            }

        } else if (tokens[0].equals("help")) {
            printHelp();

        } else if (tokens[0].equals("keyrange")) {
            try {
                KVMessage response = kvStore.requestKeyRange();
                System.out.println(PROMPT + "Server response: " + response);
            } catch (IOException e) {
                logger.error("Failed to request key range", e);
            }
        } else if (tokens[0].equals("keyrange_read")) {
            try {
                KVMessage response = kvStore.requestKeyRangeRead();
                System.out.println(PROMPT + "Server response: " + response);
            } catch (IOException e) {
                logger.error("Failed to request key range", e);
            }
        } else if (tokens[0].equals("subscribe")) {
            if (kvStore.subscribeToKeyChanges(tokens[1])) {
                System.out.println(PROMPT + "Subscribed to key " + tokens[1]);
            } else {
                System.out.println(PROMPT + "Cannot subscribe to key that doesn't exist.");
            }
        } else if (tokens[0].equals("unsubscribe")) {
            if (kvStore.unsubscribeFromKeyChanges(tokens[1])) {
                System.out.println(PROMPT + "Unsubscribed from key " + tokens[1]);
            } else {
                System.out.println(PROMPT + "Not subscribed to key " + tokens[1]);
            }
        } else {
            printError("Unknown command");
            printHelp();
        }
    }

    private void disconnect() {
        if (kvStore != null) {
            kvStore.disconnect();
            kvStore = null;
        }
    }

    public void notifySubscribedKeyChange(KVMessage response) {
        if (response.getValue().equals("null")) {
            // The key-value pair has been deleted
            System.out.print("Key-value pair for the following subscribed key has been deleted:\n" + PROMPT + response.getKey() + "\n" + PROMPT);
        } else {
            System.out.print("Value for subscribed key has changed:\n" + PROMPT + "Key: " + response.getKey() + "\n" + PROMPT + "New value: " + response.getValue() + "\n"+ PROMPT);
        }
    }

    private void printHelp() {
        StringBuilder sb = new StringBuilder();
        sb.append(PROMPT).append("KV CLIENT HELP (Usage):\n");
        sb.append(PROMPT);
        sb.append("::::::::::::::::::::::::::::::::");
        sb.append("::::::::::::::::::::::::::::::::\n");
        sb.append(PROMPT).append("connect <host> <port>");
        sb.append("\t establishes a connection to a server\n");
        sb.append(PROMPT).append("put <key> <value>");
        sb.append("\t\t sends a key-value pair to the server \n");
        sb.append(PROMPT).append("get <key>");
        sb.append("\t\t\t sends a key to the server and gets the value assigned to it\n");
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

    private void printPossibleLogLevels() {
        System.out.println(PROMPT + "Possible log levels are:");
        System.out.println(PROMPT + "ALL | DEBUG | INFO | WARN | ERROR | FATAL | OFF");
    }

    private String setLevel(String levelString) {
        if (levelString.equals(Level.ALL.toString())) {
            logger.setLevel(Level.ALL);
            return Level.ALL.toString();
        } else if (levelString.equals(Level.DEBUG.toString())) {
            logger.setLevel(Level.DEBUG);
            return Level.DEBUG.toString();
        } else if (levelString.equals(Level.INFO.toString())) {
            logger.setLevel(Level.INFO);
            return Level.INFO.toString();
        } else if (levelString.equals(Level.WARN.toString())) {
            logger.setLevel(Level.WARN);
            return Level.WARN.toString();
        } else if (levelString.equals(Level.ERROR.toString())) {
            logger.setLevel(Level.ERROR);
            return Level.ERROR.toString();
        } else if (levelString.equals(Level.FATAL.toString())) {
            logger.setLevel(Level.FATAL);
            return Level.FATAL.toString();
        } else if (levelString.equals(Level.OFF.toString())) {
            logger.setLevel(Level.OFF);
            return Level.OFF.toString();
        } else {
            return LogSetup.UNKNOWN_LEVEL;
        }
    }

    public void reConnect() {
//        kvStore = new KVStore();
    }

    public void handleStatus(KVCommInterface.SocketStatus status) {
        if (status == KVCommInterface.SocketStatus.CONNECTED) {
            System.out.println(PROMPT + "Connected to server: " + hostname + " / " + port);
        } else if (status == KVCommInterface.SocketStatus.DISCONNECTED) {
            System.out.println(PROMPT + "Connection terminated: " + hostname + " / " + port);
        } else if (status == KVCommInterface.SocketStatus.CONNECTION_LOST) {
            System.out.println(PROMPT + "Connection lost: " + hostname + " / " + port);
        }
    }

    private void printError(String error) {
        System.out.println(PROMPT + "Error! " + error);
    }

    /**
     * Main entry point for the echo server application.
     * @param args contains the port number at args[0].
     */
    public static void main(String[] args) {
        try {
            new LogSetup("logs/client.log", Level.OFF);
            KVClient client = new KVClient();
            client.run();
        } catch (IOException e) {
            System.out.println("Error! Unable to initialize logger!");
            e.printStackTrace();
            System.exit(1);
        }
    }

    @Override
    public void newConnection(String hostname, int port) throws IOException {
        kvStore = new KVStore(hostname, port);
        kvStore.addInterface(this);
        kvStore.connect();
    }

    @Override
    public KVCommInterface getStore() {
        return kvStore;
    }


    public void handleMessage(KVMessage msg) {
        System.out.println(PROMPT + "Received message from server: " + msg.getStatus() + " - " + msg.getValue());
    }
}

