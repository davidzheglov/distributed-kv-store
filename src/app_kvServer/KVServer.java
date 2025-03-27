package app_kvServer;

import logger.LogSetup;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import shared.HashHelper;
import shared.messages.ECSMessage;
import shared.messages.IECSMessage;

import java.io.*;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class KVServer extends Thread implements IKVServer {
	private static Logger logger = Logger.getRootLogger();

	private static int port;
	private int cacheSize;
	private String strategy;
	private ServerSocket serverSocket;
	private boolean running;
	private static Path dbdir = Paths.get("src/app_kvServer");
	private DatabaseDriver dbDriver;
	private Cache cache;
	private static String bindAddr = "localhost";

	private Set<ClientConnection> clientConnections;

//	private TreeSet<String> metadata; // if metadata is stored in clever way, each update would only affect at most 3 elements
//										// Or just store it as a bunch of String, actually not a bad idea as it is useless for server
//										// Or request from ECS, such that it does not have to update all the time

	private static String ECSAddr = "localhost";
	private static int ECSPort = 8080;
	private static int TRANSFER_PORT = 8081; //reserved for the transfer listening

	private String HashValue = null;
	private String prevNodeHashValue = null;

	private ECSConnection ECS;
	private boolean serverOpened = false;
	private boolean serverWriteLock = false;
	private ServerConnection serverConn; // it doesn't always exist =
	// is available only when we have the dataTransfer. it is closed after transfer is completed.
	private IncomingTransfer incomingTransfer;


    public KVServer(int port, int cacheSize, String strategy) {
		this.port = port;
		this.cacheSize = cacheSize;
		this.strategy = strategy;
		this.cache = new Cache(cacheSize, strategy); // Initialize cache
		dbDriver = new DatabaseDriver(dbdir, Integer.toString(KVServer.port));
        try {
            dbDriver.connect();
        } catch (IOException e) {
			logger.error("Invalid directory: ", e);
            throw new RuntimeException(e);
        }
		ECS = new ECSConnection(this, ECSAddr, ECSPort, bindAddr, port);
		clientConnections = new HashSet<>();
        this.start();
	}

	@Override
	public int getPort() {
		return port;
	}

	@Override
	public String getHostname() {
		return serverSocket.getInetAddress().getHostName();
	}

	@Override
	public CacheStrategy getCacheStrategy() {
		return CacheStrategy.valueOf(strategy);
	}

	@Override
	public int getCacheSize() {
		return cacheSize;
	}

	public Cache getCache() {
		return cache;
	}

	@Override
	public boolean inStorage(String key) {
		String value = dbDriver.findKey(key);
		if(value != null) {
			logger.info("Retrieved key '" + key + "' from storage.");
			return true;
		}
		return false;
	}

	@Override
	public boolean inCache(String key) {
		return cache.get(key) != null;
	}

	public boolean isInRange(String key) {
		String hashedKey = HashHelper.toMD5Hash(key);
		BigInteger hash = new BigInteger(hashedKey, 16);
		BigInteger rangeFrom = new BigInteger(prevNodeHashValue, 16);
		BigInteger rangeTo = new BigInteger(HashValue, 16);
		// ordinary case: prevNode<key<curNode
		if(hash.compareTo(rangeFrom) == 1 && hash.compareTo(rangeTo) == -1) {
			return true;
		}
		//edge case: prevNode>curNode>key
		else if(rangeFrom.compareTo(rangeTo) == 1) {
			if(hash.compareTo(rangeFrom) == 1 || hash.compareTo(rangeTo) == -1){
				return true;
			}
		}
		return false;
	}

	@Override
	public String getKV(String key) throws Exception {
		// Check cache first
		String value = cache.get(key);
		if (value != null) {
			logger.info("Retrieved key '" + key + "' from cache.");
			return value;
		}

		// Check storage
		value = dbDriver.findKey(key);
		if(value != null) {
			cache.put(key, value); // Update cache
			logger.info("Retrieved key '" + key + "' from storage.");
			return value;
		}
		logger.info("Key '" + key + "' not found.");
		return null;
	}

	@Override
	public Boolean putKV(String key, String value) throws Exception {
		if (value == null) {
			// Handle DELETE request
			if(deleteFromStorage(key)){
				cache.put(key, "null"); // Remove from cache
				return true;
			}
		} else {
			// Handle PUT request
			if(writeToStorage(key, value)){
				cache.put(key, value); // Update cache
				return true;
			}
		}
		return false;
	}

	private Boolean writeToStorage(String key, String value) throws Exception {
		boolean keyExists = inStorage(key);
		if(keyExists) {
			if(dbDriver.updateKeyValue(key, value)){
				logger.info("Updated key '" + key + "' with value '" + value + "'.");
			}
			else {
				logger.error("Attempt to update key '" + key + "' with value '" + value + "' failed!");
				return false;
			}
		}
		else {
			if(dbDriver.storeKeyValue(key, value)){
				logger.info("Stored key '" + key + "' with value '" + value + "'.");
			}
			else {
				logger.error("Attempt to store key '" + key + "' with value '" + value + "' failed!");
				return false;
			}
		}
		return true;
	}

	private Boolean deleteFromStorage(String key) throws Exception {
		if(dbDriver.deleteKeyValue(key)){
			logger.info("Deleted key '" + key + "' from storage and cache.");
		}
		else {
			logger.info("Attempt to delete key '" + key + "' from storage and cache failed!");
			return false;
		}
		return true;
	}

	@Override
	public void clearCache() {
		cache.clearAll();
		logger.info("Cache cleared.");
	}

	@Override
	public void clearStorage() {
		try {
			dbDriver.clearKeyValue();
		} catch (Exception e) {
			logger.error("Error clearing storage: ", e);
		}
	}

	public String getPrevNodeHashValue() {
		return prevNodeHashValue;
	}

	public void setPrevNodeHashValue(String prevNodeHashValue) {
		this.prevNodeHashValue = prevNodeHashValue;
	}

	public String getHashValue() {
		return HashValue;
	}

	public void setHashValue(String hashValue) {
		HashValue = hashValue;
	}

	public void transfer(String rangeFrom, String rangeTo, String dest) {
//		ECS.transferComplete();
		List<String> kvTriples = dbDriver.findKeyWithHash(rangeFrom, rangeTo);
		// we need to get the dest
		// String dest = receiverNode.getNodeHost()+":"+receiverNode.getNodePort();
		String[] host_port = dest.split(":");
		String host = host_port[0];
//		int port = Integer.parseInt(host_port[1]);

		//here I need to create a socket to connect to the server of interest (receiver)
		serverConn = new ServerConnection(this, host, 12345);
		for (String kvTriple : kvTriples) {
			//mb synchronization is needed
			serverConn.sendValue(kvTriple);
		}
		serverConn.sendValue("\0"); // End of message
		serverConn.waitForAck(); // Wait for receiver to copy the data, which will be notified by breaking the connection
		serverConn.closeConnection();
		//Assume the transfer process end
		// delete the data in the database
		for (String kvTriple : kvTriples) {
			String[] tokens = kvTriple.split(",");
			String key = tokens[1];
            try {
                this.deleteFromStorage(key);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
//		logger.info("Sender: Transfer complete");
        ECS.transferComplete();
	}

	// this is when the server is catching the incoming data
	public void receiveTransfer(){
		incomingTransfer = new IncomingTransfer(this);
	}
	public void storeTransferred(List<String> receivedData) {
//		ECS.transferComplete();
		for (String received : receivedData) {
			String[] tokens = received.split(",");
			String key = tokens[1];
			String value = tokens[2];
			if (key != null && value != null) {
				try {
					this.putKV(key, value);
				} catch (Exception e) {
					throw new RuntimeException(e);
				}
			}
        }
//		incomingTransfer.setRunning(false);
//		logger.info("Receiver: Transfer complete");
//		ECS.transferComplete();
	}

	public ECSConnection getECS() {
		return ECS;
	}

	public void closeServer() {
		// TODO
		serverOpened = false;
	}
	public boolean isServerOpened() {
		return serverOpened;
	}


	public boolean isServerWriteLock() {
		return serverWriteLock;
	}

	public void openServer() {
		//TODO
		serverOpened = true;
	}

	public void lock() {
		//TODO
		logger.info("Server locked");
		serverWriteLock = true;
	}

	public void unlock() {
		//TODO
		logger.info("Server unlocked");
		serverWriteLock = false;
	}

	@Override
	public void run() {
		try {
			InetAddress inetAddress = InetAddress.getByName(bindAddr);
			serverSocket = new ServerSocket(port, 50, inetAddress);
			logger.info("Server started on port " + port);
			running = true;

			while (running) {
				try {
					Socket clientSocket = serverSocket.accept();
					logger.info("New connection from " + clientSocket.getInetAddress());

					// Handle client connection in a new thread
					ClientConnection clientConnection = new ClientConnection(clientSocket, this);
					new Thread(clientConnection).start();
					clientConnections.add(clientConnection);
				} catch (IOException e) {
					if(!serverSocket.isClosed()) logger.error("Error accepting client connection: ", e);
				}
			}
		} catch (IOException e) {
			logger.error("Error starting server: ", e);
		}
	}

	@Override
	// TODO simulate crash
	public void kill() {
		ECS.closeNotify();
		logger.info("KVServer: going to close down");
		running = false;
        try {
            serverSocket.close();
        } catch (IOException e) {
			logger.info("Server socket closed.");
        }
		logger.info("Server shutdown.");
    }

	@Override
	// TODO graceful shutdown
	public void close() {
		// must wait until all ECS-related cmd, such as transfer, initalize, to complete
//		while(busy) {
//
//		}
		ECS.closeNotify();
		logger.info("KVServer: going to close down");
		running = false;
		dbDriver.disconnect();
		try {
			for(ClientConnection connection: clientConnections) {
				connection.setRunning(false);
			}
			logger.info("ClientConnection sessions closed.");
			ECS.close();
			logger.info("Server to ECS connection closed");
			if (serverSocket != null) {
				serverSocket.close();
				logger.info("Server socket closed.");
			}
		} catch (IOException e) {
			logger.error("Error closing server socket: ", e);
		}
	}

	public static String getBindAddr() {
		return bindAddr;
	}

	public static void printHelp() {
		System.out.println("List of command line parameters: ");
		System.out.println("-p\t\tSets the port of the server");
		System.out.println("-a\t\tWhich address the server should listen to, set the default to localhost");
		System.out.println("-d\t\tDirectory for files (Put here the files you need to persist the data, the directory is created upfront and you can rely on that it exists)");
		System.out.println("-l\t\tRelative path of the logfile, e.g., “echo.log”, set the default to be current directory");
		System.out.println("-ll\t\tLoglevel, e.g., INFO, ALL, …, set the default to be ALL");
		System.out.println("-h\t\tDisplay the help");
	}

	public static void main(String[] args) throws Exception {
		int port = 8080;
		String logdir = "logs/server.log";
		Level loglevel = Level.ALL;
		for (int i = 0; i < args.length; i++) {
			if(args[i].equals("-p")){
				i++;
				int p;
				try {
					p = Integer.parseInt(args[i]);
				} catch (NumberFormatException e) {
					throw new RuntimeException("You have entered an invalid port number! Try another port number");
				}
				if (p < 1024) {
					System.out.println("You have entered an invalid port number! Try another port number" +
							" (Note: port number has to be larger than 1024)");
					System.exit(1);
				}
				port = p;
			}
			else if(args[i].equals("-a")) {
				i++;
				bindAddr = args[i];
			}
			else if(args[i].equals("-b")) {
				i++;
				String[] tmp = args[i].split(":");
				ECSAddr = tmp[0];
				ECSPort = Integer.parseInt(tmp[1]);
			}
			else if(args[i].equals("-d")) {
				i++;
				dbdir = Paths.get(args[i]);
			}
			else if(args[i].equals("-l")) {
				i++;
				logdir = args[i];
			}
			else if(args[i].equals("ll")) {
				i++;
				loglevel = Level.toLevel(args[i]);
			}
			else if(args[i].equals("-h")) {
				printHelp();
			}
			else if(args[i].equals("-p")) {
				i++;
				port = Integer.parseInt(args[i]);
			}
		}
		try {
			// Initialize Log4j
			new LogSetup(logdir, loglevel); // Log to both console and file
			logger.info("Log4j initialized successfully.");
		} catch (IOException e) {
			System.out.println("Error! Unable to initialize logger!");
			e.printStackTrace();
			System.exit(1);
		}
		// Start the server
		KVServer server = new KVServer(port, 10, "FIFO");
		Runtime.getRuntime().addShutdownHook(new Thread() {
			@Override
			public void run() {
				server.kill();
			}
		});
	}


}
