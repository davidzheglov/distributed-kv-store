package client;

import app_kvClient.KVClient;
import org.apache.log4j.Logger;
import shared.messages.KVMessage;
import shared.messages.KVMessageImpl;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.Socket;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class KVStore implements KVCommInterface, Runnable {
	private Logger logger = Logger.getRootLogger();
	private String address;
	private int port;
	private Socket socket;
	private ObjectOutputStream out;
	private ObjectInputStream in;
	private Set<KVClient> interfaces;
	private boolean running;
	private BlockingQueue<KVMessage> responseQueue; // Queue for server responses

	public KVStore(String address, int port) {
		this.address = address;
		this.port = port;
		this.running = true;
		this.interfaces = new HashSet<>();
		this.responseQueue = new LinkedBlockingQueue<>();
		System.out.println("Connecting to " + this.address + ":" + this.port);
		logger.info("Connecting to " + address + ":" + port);
	}

	@Override
	public void connect() throws IOException {
		try {
			socket = new Socket(address, port);
			out = new ObjectOutputStream(socket.getOutputStream());
			in = new ObjectInputStream(socket.getInputStream());
			logger.info("Connection established to " + address + ":" + port);

			// Start a thread to listen for server responses
			new Thread(this).start();
		} catch (IOException e) {
			logger.error("Connection could not be established!", e);
			throw e;
		}
	}

	@Override
	public void run() {
		while (isRunning()) {
			try {
				// Wait for a message from the server
				KVMessage response = (KVMessage) in.readObject();
				logger.info("Received response from server: " + response.getStatus());

				// Add the response to the queue
				responseQueue.put(response);

				// Notify all registered clients
				for (KVClient client : interfaces) {
					client.handleMessage(response);
				}
			} catch (IOException e) {
				if (isRunning()) {
					logger.error("Connection lost!", e);
					try {
						tearDownConnection();
						for (KVClient client : interfaces) {
							client.handleStatus(SocketStatus.CONNECTION_LOST);
						}
					} catch (IOException ioe) {
						logger.error("Unable to close connection!", ioe);
					}
				}
				break;
			} catch (ClassNotFoundException e) {
				logger.error("Unknown object type received from server!", e);
			} catch (InterruptedException e) {
				logger.error("Interrupted while waiting to add response to queue!", e);
			}
		}
	}

	@Override
	public synchronized void disconnect() {
		logger.info("Trying to close connection ...");
		try {
			tearDownConnection();
			for (KVClient client : interfaces) {
				client.handleStatus(SocketStatus.DISCONNECTED);
			}
		} catch (IOException ioe) {
			logger.error("Unable to close connection!", ioe);
		}
	}

	@Override
	public KVMessage put(String key, String value) throws IOException {
		// Create a PUT request message
		KVMessageImpl msg = new KVMessageImpl(KVMessage.StatusType.PUT, key, value);

		// Send the request to the server
		out.writeObject(msg);
		logger.info("Sent PUT request: " + key + " -> " + value);

		// Wait for the server's response from the queue
		try {
			return responseQueue.take();
		} catch (InterruptedException e) {
			logger.error("Interrupted while waiting for server response!", e);
			throw new IOException("Failed to receive server response", e);
		}
	}

	@Override
	public KVMessage get(String key) throws IOException {
		// Create a GET request message
		KVMessageImpl msg = new KVMessageImpl(KVMessage.StatusType.GET, key);

		// Send the request to the server
		out.writeObject(msg);
		logger.info("Sent GET request: " + key);

		// Wait for the server's response from the queue
		try {
			return responseQueue.take();
		} catch (InterruptedException e) {
			logger.error("Interrupted while waiting for server response!", e);
			throw new IOException("Failed to receive server response", e);
		}
	}

	public synchronized boolean isRunning() {
		return running;
	}

	public synchronized void setRunning(boolean run) {
		running = run;
	}

	public void addInterface(KVClient single_interface) {
		interfaces.add(single_interface);
	}

	private void tearDownConnection() throws IOException {
		setRunning(false);
		logger.info("Tearing down the connection ...");
		if (socket != null) {
			try {
				in.close();
			} catch (IOException e) {
				logger.error("Error closing input stream", e);
			}
			try {
				out.close();
			} catch (IOException e) {
				logger.error("Error closing output stream", e);
			}
			try {
				socket.close();
			} catch (IOException e) {
				logger.error("Error closing socket", e);
			}
			socket = null;
			logger.info("Connection closed!");
		}
	}
}
