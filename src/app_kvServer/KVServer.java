package app_kvServer;

import logger.LogSetup;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;

import java.io.*;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.sql.SQLException;

public class KVServer extends Thread implements IKVServer {
	private static Logger logger = Logger.getRootLogger();

	private int port;
	private int cacheSize;
	private String strategy;
	private ServerSocket serverSocket;
	private boolean running;
	private static String dbdir = "src/app_kvServer/KV.db";
	private DatabaseDriver dbDriver;
	private Cache cache;
	private static InetAddress allowedAddr = null;

	public KVServer(int port, int cacheSize, String strategy) {
		this.port = port;
		this.cacheSize = cacheSize;
		this.strategy = strategy;
		this.cache = new Cache(cacheSize, strategy); // Initialize cache
		dbDriver = new DatabaseDriver(dbdir);
		dbDriver.connect();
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
		try {
			String value = dbDriver.findKey(key);
			if(value != null) {
				logger.info("Retrieved key '" + key + "' from storage.");
				return true;
			}
		} catch (SQLException e) {
			logger.error("Error reading from storage: ", e);
		}
		return false;
	}

	@Override
	public boolean inCache(String key) {
		return cache.get(key) != null;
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
		try {
			value = dbDriver.findKey(key);
			if(value != null) {
				cache.put(key, value); // Update cache
				logger.info("Retrieved key '" + key + "' from storage.");
				return value;
			}
		} catch (SQLException e) {
			logger.error("Error reading from storage: ", e);
			throw new Exception("Failed to read from storage.");
		}

		logger.info("Key '" + key + "' not found.");
		return null;
	}

	@Override
	public void putKV(String key, String value) throws Exception {
		if (value == null) {
			// Handle DELETE request
			deleteFromStorage(key);
			cache.put(key, "null"); // Remove from cache
			logger.info("Deleted key '" + key + "' from storage and cache.");
		} else {
			// Handle PUT request
			writeToStorage(key, value);
			cache.put(key, value); // Update cache
			logger.info("Stored key '" + key + "' with value '" + value + "'.");
		}
	}

	private void writeToStorage(String key, String value) throws Exception {
		boolean keyExists = inStorage(key);
		if(keyExists) {
			dbDriver.updateKeyValue(key, value);
		}
		else {
			dbDriver.storeKeyValue(key, value);
		}
	}

	private void deleteFromStorage(String key) throws Exception {
		dbDriver.deleteKeyValue(key);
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

	@Override
	public void run() {
		try {
			serverSocket = new ServerSocket(port);
			logger.info("Server started on port " + port);
			running = true;

			while (running) {
				try {
					Socket clientSocket = serverSocket.accept();
					logger.info("New connection from " + clientSocket.getInetAddress() + " received");

					// Handle client connection in a new thread
					// Check whether there is address restriction
					if(allowedAddr == null || clientSocket.getInetAddress() == allowedAddr) {
						ClientConnection clientConnection = new ClientConnection(clientSocket, this);
						new Thread(clientConnection).start();
						logger.info("New connection from " + clientSocket.getInetAddress() + " accepted");
					}
				} catch (IOException e) {
					logger.error("Error accepting client connection: ", e);
				}
			}
		} catch (IOException e) {
			logger.error("Error starting server: ", e);
		} finally {
			kill();
		}
	}

	@Override
	public void kill() {
		running = false;
		dbDriver.disconnect();
		try {
			if (serverSocket != null) {
				serverSocket.close();
				logger.info("Server socket closed.");
			}
		} catch (IOException e) {
			logger.error("Error closing server socket: ", e);
		}
	}

	@Override
	public void close() {
		kill();
	}

	//TODO: printHelp
	public static void printHelp() {
		System.out.println("Help");
	}

	public static void main(String[] args) throws Exception {
		int port = 8080;
		InetAddress allowedAddr = InetAddress.getByName("localhost");
		String dbdir = "src/app_kvServer";
		String logdir = "logs/server.log";
		Level loglevel = Level.ALL;
		for (int i = 0; i < args.length; i++) {
			if(args[i].equals("-p")){
				i++;
				port = Integer.parseInt(args[i]);
			}
			else if(args[i].equals("-a")) {
				i++;
				allowedAddr = InetAddress.getByName(args[i]);
			}
			else if(args[i].equals("-d")) {
				i++;
				dbdir = args[i];
			}
			else if(args[i].equals("-l")) {
				i++;
				logdir = args[i];
			}
			else if(args[i].equals("h")) {
				printHelp();
			}
		}
		KVServer.allowedAddr = allowedAddr;
		File dir2db = new File(dbdir);
		if (!dir2db.exists()) {
			dir2db.mkdirs();
		}
		dbdir+="/KV.db";
		KVServer.dbdir = dbdir;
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
	}
}
