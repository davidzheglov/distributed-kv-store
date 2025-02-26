package app_kvServer;

import logger.LogSetup;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import shared.messages.KVMessage;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;

public class KVServer extends Thread implements IKVServer {
	private static Logger logger = Logger.getRootLogger();

	private int port;
	private int cacheSize;
	private String strategy;
	private ServerSocket serverSocket;
	private boolean running;
	private Path path = Paths.get("src/app_kvServer/KVDB.txt"); // File storage path
	private Cache cache;

	public KVServer(int port, int cacheSize, String strategy) {
		this.port = port;
		this.cacheSize = cacheSize;
		this.strategy = strategy;
		this.cache = new Cache(cacheSize, strategy); // Initialize cache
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

	@Override
	public boolean inStorage(String key) {
		try {
			BufferedReader reader = Files.newBufferedReader(path, Charset.defaultCharset());
			String line;
			while ((line = reader.readLine()) != null) {
				String[] KVPair = line.split("\\s+");
				if (key.equals(KVPair[0])) {
					return true;
				}
			}
		} catch (IOException e) {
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
		try (BufferedReader reader = Files.newBufferedReader(path, Charset.defaultCharset())) {
			String line;
			while ((line = reader.readLine()) != null) {
				String[] KVPair = line.split("\\s+");
				if (key.equals(KVPair[0])) {
					value = KVPair[1];
					cache.put(key, value); // Update cache
					logger.info("Retrieved key '" + key + "' from storage.");
					return value;
				}
			}
		} catch (IOException e) {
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

	private void writeToStorage(String key, String value) throws IOException {
		ArrayList<String> lines = new ArrayList<>();
		boolean keyExists = false;

		// Read all lines and update the key if it exists
		try (BufferedReader reader = Files.newBufferedReader(path, Charset.defaultCharset())) {
			String line;
			while ((line = reader.readLine()) != null) {
				String[] KVPair = line.split("\\s+");
				if (KVPair[0].equals(key)) {
					lines.add(key + " " + value); // Update the value
					keyExists = true;
				} else {
					lines.add(line);
				}
			}
		}

		// If the key doesn't exist, add it
		if (!keyExists) {
			lines.add(key + " " + value);
		}

		// Write all lines back to the file
		try (BufferedWriter writer = Files.newBufferedWriter(path, Charset.defaultCharset())) {
			for (String line : lines) {
				writer.write(line);
				writer.newLine();
			}
		}
	}

	private void deleteFromStorage(String key) throws IOException {
		ArrayList<String> lines = new ArrayList<>();

		// Read all lines and skip the key to be deleted
		try (BufferedReader reader = Files.newBufferedReader(path, Charset.defaultCharset())) {
			String line;
			while ((line = reader.readLine()) != null) {
				String[] KVPair = line.split("\\s+");
				if (!KVPair[0].equals(key)) {
					lines.add(line);
				}
			}
		}

		// Write all lines back to the file
		try (BufferedWriter writer = Files.newBufferedWriter(path, Charset.defaultCharset())) {
			for (String line : lines) {
				writer.write(line);
				writer.newLine();
			}
		}
	}

	@Override
	public void clearCache() {
		cache.clearAll();
		logger.info("Cache cleared.");
	}

	@Override
	public void clearStorage() {
		try (BufferedWriter writer = Files.newBufferedWriter(path, Charset.defaultCharset())) {
			writer.write(""); // Clear the file
			logger.info("Storage cleared.");
		} catch (IOException e) {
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
					logger.info("New connection from " + clientSocket.getInetAddress());

					// Handle client connection in a new thread
					ClientConnection clientConnection = new ClientConnection(clientSocket, this);
					new Thread(clientConnection).start();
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

	public static void main(String[] args) {
		try {
			// Initialize Log4j
			new LogSetup("logs/server.log", Level.ALL); // Log to both console and file
			logger.info("Log4j initialized successfully.");

			// Start the server
			KVServer server = new KVServer(50000, 10, "FIFO");
		} catch (IOException e) {
			System.out.println("Error! Unable to initialize logger!");
			e.printStackTrace();
			System.exit(1);
		}
	}
}
