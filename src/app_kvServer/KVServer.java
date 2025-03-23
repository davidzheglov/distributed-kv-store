package app_kvServer;

import logger.LogSetup;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;

import java.io.*;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;

public class KVServer extends Thread implements IKVServer {
	private static Logger logger = Logger.getRootLogger();

	private int port;
	private int cacheSize;
	private String strategy;
	private ServerSocket serverSocket;
	private boolean running;
	private static Path dbdir = Paths.get("src/app_kvServer");
	private DatabaseDriver dbDriver;
	private Cache cache;
	private static InetAddress bindAddr;

	private Set<ClientConnection> clientConnections;

    static {
        try {
            bindAddr = InetAddress.getByName("localhost");
        } catch (UnknownHostException e) {
			logger.error("Invalid bind address: ", e);
            throw new RuntimeException(e);
        }
    }

    public KVServer(int port, int cacheSize, String strategy) {
		this.port = port;
		this.cacheSize = cacheSize;
		this.strategy = strategy;
		this.cache = new Cache(cacheSize, strategy); // Initialize cache
		dbDriver = new DatabaseDriver(dbdir);
        try {
            dbDriver.connect();
        } catch (IOException e) {
			logger.error("Invalid directory: ", e);
            throw new RuntimeException(e);
        }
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

	@Override
	public void run() {
		try {
			serverSocket = new ServerSocket(port, 50, bindAddr);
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
					logger.error("Error accepting client connection: ", e);
				}
			}
		} catch (IOException e) {
			logger.error("Error starting server: ", e);
		}
	}

	@Override
	public void kill() {
		running = false;
        try {
            serverSocket.close();
        } catch (IOException e) {
			logger.info("Server socket closed.");
        }
		logger.info("Server shutdown.");
    }

	@Override
	public void close() {
		running = false;
		dbDriver.disconnect();
		try {
			for(ClientConnection connection: clientConnections) {
				connection.setRunning(false);
			}
			logger.info("ClientConnection sessions closed.");
			if (serverSocket != null) {
				serverSocket.close();
				logger.info("Server socket closed.");
			}
		} catch (IOException e) {
			logger.error("Error closing server socket: ", e);
		}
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
				bindAddr = InetAddress.getByName(args[i]);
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
	}
}
