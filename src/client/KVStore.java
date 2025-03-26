package client;

import app_kvClient.KVClient;
import org.apache.log4j.Logger;
import shared.messages.KVMessage;
import shared.messages.KVMessageImpl;

import java.io.*;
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
	private OutputStream out;
	private InputStream in;
	private Set<KVClient> interfaces;
	private boolean running;

	public KVStore(String address, int port) {
		this.address = address;
		this.port = port;
		this.running = true;
		this.interfaces = new HashSet<>();
		this.responseQueue = new LinkedBlockingQueue<>();
	}

	@Override
	public void connect() throws IOException {
		try {
			socket = new Socket(address, port);
			out = socket.getOutputStream();
			in = socket.getInputStream();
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
				KVMessage response = KVMessageImpl.toKVMessage(in);
				logger.info("Received response from server: " + response.getStatus());

				// Add the response to the queue
				responseQueue.put(response);

				// Notify all registered clients
				notifyClients(response);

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
			} catch (InterruptedException e) {
				logger.error("Interrupted while waiting to add response to queue!", e);
			}
		}
	}

	public void notifyClients(KVMessage response) {
		for (KVClient client : interfaces) {
			client.handleMessage(response);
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

	public void sendMsg(String msg) {
        try {
            out.write(msg.getBytes());
        } catch (IOException e) {
            logger.error("Fail to send message: ", e);
        }

    }

	@Override
	public KVMessage put(String key, String value) throws IOException {
		// Create a PUT request message
		String msg = "PUT "+key+" "+value;
//		KVMessageImpl msg = new KVMessageImpl(KVMessage.StatusType.PUT, key, value);

		// Send the request to the server
		sendMsg(msg);
//		out.write(msg.toString().getBytes());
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
		String msg = "GET "+key;
//		KVMessageImpl msg = new KVMessageImpl(KVMessage.StatusType.GET, key);

		// Send the request to the server
		sendMsg(msg);
//		out.write(msg.toString().getBytes());
		logger.info("Sent GET request: " + key);

		// Wait for the server's response from the queue
		try {
			return responseQueue.take();
		} catch (InterruptedException e) {
			logger.error("Interrupted while waiting for server response!", e);
			throw new IOException("Failed to receive server response", e);
		}
	}

	public KVMessage requestKeyRange() {
		String msg = "KEYRANGE";
		sendMsg(msg);
		logger.info("KVClient: send KEYRANGE request");

		try {
			return responseQueue.take();
		} catch (InterruptedException e) {
			logger.error("Interrupted while waiting for server response!", e);
			throw new RuntimeException("Failed to receive server response", e);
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

	class ResponseHandler {
		private BlockingQueue<KVMessage> responseQueue; // Queue for server responses

		private void handleResponse(KVMessage response) {
			if (response.getStatus() == SERVER_NOT_RESPONSIBLE) {
				logger.info("Server not responsible for key", );

			}
			responseQueue.put(response);
		}

		public KVMessage getResponse() {
			return response;
		}
	}
}
