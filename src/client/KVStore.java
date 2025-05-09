package client;

import app_kvClient.KVClient;
import org.apache.log4j.Logger;
import shared.HashHelper;
import shared.ServerNodes.ServerNode;
import shared.ServerNodes.StringToTreeMapConverter;
import shared.messages.KVMessage;
import shared.messages.KVMessageImpl;

import java.io.*;
import java.net.Socket;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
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
	private BlockingQueue<KVMessage> responseQueue;
	TreeMap<String, ServerNode> nodes;
	private Set<String> subscribedKeys;

	private KVMessage testNotificationStub;

	public KVStore(String address, int port) {
		this.address = address;
		this.port = port;
		this.running = true;
		this.interfaces = new HashSet<>();
		this.responseQueue = new LinkedBlockingQueue<>();
		this.subscribedKeys = new HashSet<>();
	}

	@Override
	public void connect() throws IOException {
		try {
			constructSocket();
			logger.info("Connection established to " + address + ":" + port);
			initializeIOStreams();
			// Start a thread to listen for server responses
			new Thread(this).start();
			register();
		} catch (IOException e) {
			logger.error("Connection could not be established!", e);
			throw e;
		}
	}
	public void constructSocket() throws IOException {
		socket = new Socket(address, port);
		logger.info("Connection established to " + address + ":" + port);
	}
	public void initializeIOStreams() throws IOException{
		out = socket.getOutputStream();
		in = socket.getInputStream();
	}

	@Override
	public void run() {
		while (isRunning()) {
			try {
				// Wait for a message from the server
				KVMessage response = KVMessageImpl.toKVMessage(in);
				//maybe we don't need to send the kvmessage, just string to client
				logger.info("Received response from server: " + response);

				// Add the response to the queue
				if(response != null) responseQueue.put(response);

				if (response.getStatus() == KVMessage.StatusType.SUBSCRIBE_RESPONSE) {
					testNotificationStub = response;
					notifyClientIfSubscribedKeyHasChanged();
				}
				// Notify all registered clients
//				notifyClients(response);

			} catch (IOException e) {

//				if (isRunning()) {
//					logger.error("Connection lost!", e);
//					try {
//						tearDownConnection();
//						for (KVClient client : interfaces) {
//							client.handleStatus(SocketStatus.CONNECTION_LOST);
//						}
//					} catch (IOException ioe) {
//						logger.error("Unable to close connection!", ioe);
//					}
//				}
//				break;
			} catch (InterruptedException e) {
				logger.error("Interrupted while waiting to add response to queue!", e);
			}
		}
	}

//	public void notifyClients(KVMessage response) {
//		for (KVClient client : interfaces) {
//			client.handleMessage(response);
//		}
//	}

	private void notifyClientIfSubscribedKeyHasChanged() {
        KVMessage response = null;
        try {
            response = responseQueue.take();
        } catch (InterruptedException e) {
			throw new RuntimeException(e);
		}
        if (subscribedKeys.contains(response.getKey())) {
			for (KVClient client : interfaces) {
				client.notifySubscribedKeyChange(response);
			}
			if (response.getValue().equals("null")) {
				subscribedKeys.remove(response.getKey());
			}
		}
	}

	public KVMessage getTestNotificationStub() {
		return testNotificationStub;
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

	public void sendMsg(String msg) throws IOException {
		out.write(msg.getBytes());
		out.flush();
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
			KVMessage response =  responseQueue.take();
			if (response.getStatus() == KVMessage.StatusType.SERVER_NOT_RESPONSIBLE) {
				logger.info("Server not responsible for key: " + key);
				KVMessage metadataResponse = requestKeyRange();
				nodes = StringToTreeMapConverter.convert(metadataResponse.getKey());
				String hashKey = HashHelper.toMD5Hash(key);
				Map.Entry<String, ServerNode> serverAtSuccessorNode = nodes.higherEntry(hashKey);
				if (serverAtSuccessorNode == null) {
					serverAtSuccessorNode = nodes.firstEntry();
				}
				closeIOStreams();
				closeSocket();
				address = serverAtSuccessorNode.getValue().getHost();
				port = serverAtSuccessorNode.getValue().getPort();
				constructSocket();
				initializeIOStreams();
				register();
				sendMsg(msg);
				response = responseQueue.take();
			}
			return response;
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
			KVMessage response =  responseQueue.take();
			if (response.getStatus() == KVMessage.StatusType.SERVER_NOT_RESPONSIBLE) {
				logger.info("Server not responsible for key: " + key);
				KVMessage metadataResponse = requestKeyRange();
				nodes = StringToTreeMapConverter.convert(metadataResponse.getKey());
				String hashKey = HashHelper.toMD5Hash(key);
				Map.Entry<String, ServerNode> serverAtSuccessorNode = nodes.higherEntry(hashKey);
				if (serverAtSuccessorNode == null) {
					serverAtSuccessorNode = nodes.firstEntry();
				}
				closeIOStreams();
				closeSocket();
				address = serverAtSuccessorNode.getValue().getHost();
				port = serverAtSuccessorNode.getValue().getPort();
				constructSocket();
				initializeIOStreams();
				register();
				sendMsg(msg);
				response = responseQueue.take();
			}
			return response;
		} catch (InterruptedException e) {
			logger.error("Interrupted while waiting for server response!", e);
			throw new IOException("Failed to receive server response", e);
		}
	}

	public void register() throws IOException {
		String msg = "REGISTER client";
		sendMsg(msg);
        try {
            responseQueue.take();
        } catch (InterruptedException e) {
			logger.error("Interrupted while waiting for server response!", e);
			throw new IOException("Failed to receive server response", e);
        }
    }

	public KVMessage requestKeyRange() throws IOException {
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

	public KVMessage requestKeyRangeRead() throws IOException {
		String msg = "KEYRANGE_READ";
		sendMsg(msg);
		logger.info("KVClient: send KEYRANGE_READ request");

		try {
			return responseQueue.take();
		} catch (InterruptedException e) {
			logger.error("Interrupted while waiting for server response!", e);
			throw new RuntimeException("Failed to receive server response", e);
		}
	}

	public boolean subscribeToKeyChanges(String key) {
		if (keyExists(key)) {
			subscribedKeys.add(key);
			return true;
		}
		return false;
	}

	private boolean keyExists(String key) {
		String msg = "KEY_EXIST_CHECK " + key;
        try {
            sendMsg(msg);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        logger.info("Checking if the key " + key + " exists");

		logger.info("Sent KEY_EXIST_CHECK request: " + key);

		// Wait for the server's response from the queue
		try {
			KVMessage response =  responseQueue.take();
			if (response.getStatus() == KVMessage.StatusType.SERVER_NOT_RESPONSIBLE) {
				logger.info("Server not responsible for key: " + key);
				KVMessage metadataResponse = requestKeyRange();
				nodes = StringToTreeMapConverter.convert(metadataResponse.getKey());
				String hashKey = HashHelper.toMD5Hash(key);
				Map.Entry<String, ServerNode> serverAtSuccessorNode = nodes.higherEntry(hashKey);
				if (serverAtSuccessorNode == null) {
					serverAtSuccessorNode = nodes.firstEntry();
				}
				closeIOStreams();
				closeSocket();
				address = serverAtSuccessorNode.getValue().getHost();
				port = serverAtSuccessorNode.getValue().getPort();
				constructSocket();
				initializeIOStreams();
				register();
				sendMsg(msg);
				response = responseQueue.take();
			}
			if (response.getStatus() == KVMessage.StatusType.KEY_EXISTS) {
				return true;
			} else if (response.getStatus() == KVMessage.StatusType.KEY_DOES_NOT_EXIST) {
				return false;
			} else if (response.getStatus() == KVMessage.StatusType.KEY_EXIST_CHECK_ERROR) {
				logger.error("Received error message when checking that key exists: " + response.getKey());
				return false;
			} else {
				logger.error("Parsing response for KEY_EXIST_CHECK failed.");
				return false;
			}
		} catch (Exception e) {
			logger.error("Interrupted while waiting for server response!", e);
		}
        return true;
    }

	public boolean unsubscribeFromKeyChanges(String key) {
		if (subscribedKeys.contains(key)) {
			subscribedKeys.remove(key);
			return true;
		}
		return false;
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
			closeIOStreams();
			closeSocket();
			socket = null;
			logger.info("Connection closed!");
		}
	}

	public void closeIOStreams() {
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
	}

	public void closeSocket() {
		try {
			socket.close();
		} catch (IOException e) {
			logger.error("Error closing socket", e);
		}
	}
}

