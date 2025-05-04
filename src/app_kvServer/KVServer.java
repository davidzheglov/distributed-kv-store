package app_kvServer;

import logger.LogSetup;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import shared.HashHelper;
import shared.ServerNodes.ServerNode;

import java.io.*;
import java.math.BigInteger;
import java.net.*;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;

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
	private static String bindAddr = "0.0.0.0";

	private Set<ClientConnection> clientConnections;

	private static String ECSAddr = "localhost";
	private static int ECSPort = 8085;
	private static int TRANSFER_PORT = 8081; //reserved for the transfer listening

	private String HashValue = null;
	private String prevNodeHashValue = null;
	private String readRangeFrom = null;	// read range = [readRangeFrom, HashValue]
	private String coordinator1_IP = null;
	private int coordinator1_Port = -1;
	private String coordinator2_IP = null;
	private int coordinator2_Port = -1;

	private ECSConnection ECS;
	private boolean serverOpened = false;
	private boolean serverWriteLock = false;
	private ServerConnection serverConn; // it doesn't always exist =
	// is available only when we have the dataTransfer. it is closed after transfer is completed.
	private IncomingTransfer incomingTransfer;
	private ServerRegister serverReg;

	private ReplicaConnection[] replicas = {null, null}; // 0: my replica1, 1: my replica2

	private CoordinatorConnection coordinator1;		// act as someone's replica1
	private CoordinatorConnection coordinator2;		// act as someone's replica2

	private TreeMap<String, ServerNode> writeMetadata;
	private TreeMap<String, ServerNode> readMetadata;

    public KVServer(int port, int cacheSize, String strategy) {
		this.port = port;
		this.cacheSize = cacheSize;
		this.strategy = strategy;
		this.cache = new Cache(cacheSize, strategy); // Initialize cache
		dbDriver = new DatabaseDriver(dbdir, Integer.toString(port));
        try {
            dbDriver.connect();
        } catch (IOException e) {
			logger.error("Invalid directory: ", e);
            throw new RuntimeException(e);
        }
        try {
            ECS = new ECSConnection(this, ECSAddr, ECSPort, InetAddress.getLocalHost().getHostAddress(), port);
        } catch (UnknownHostException e) {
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

	public DatabaseDriver getDbDriver() {
		return dbDriver;
	}

	public ReplicaConnection[] getReplicas() {
		return replicas;
	}

	public CoordinatorConnection getCoordinator1() {
		return coordinator1;
	}

	public CoordinatorConnection getCoordinator2() {
		return coordinator2;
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
		//edge case: prevNode>curNode>key or key>prevNode>curNode
		else if(rangeFrom.compareTo(rangeTo) == 1) {
			if(hash.compareTo(rangeFrom) == 1 || hash.compareTo(rangeTo) == -1){
				return true;
			}
		}
		return false;
	}

	public boolean isInReadRange(String key) {
		String hashedKey = HashHelper.toMD5Hash(key);
		BigInteger hash = new BigInteger(hashedKey, 16);
		BigInteger rangeFrom = new BigInteger(readRangeFrom, 16);
		BigInteger rangeTo = new BigInteger(HashValue, 16);
		// ordinary case: prevNode<key<curNode
		if(hash.compareTo(rangeFrom) == 1 && hash.compareTo(rangeTo) == -1) {
			return true;
		}
		//edge case: prevNode>curNode>key or key>prevNode>curNode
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
		if (value == null || value.equals("null")) {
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
		int port = Integer.parseInt(host_port[1]);

		//here I need to create a socket to connect to the server of interest (receiver)
		serverConn = new ServerConnection(this, host, port);
		for (String kvTriple : kvTriples) {
			//mb synchronization is needed
			serverConn.sendValue(kvTriple);
		}
		serverConn.sendValue("\0"); // End of message
		serverConn.waitForAck(); // Wait for receiver to copy the data, which will be notified by breaking the connection
		serverConn.closeConnection();
		// Assume the transfer process end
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
//	public void receiveTransfer(){
//		incomingTransfer = new IncomingTransfer(this);
//	}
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
					logger.error("receivedData error ",e);
					break;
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

	public TreeMap<String, ServerNode> getMetadata() {
		return writeMetadata;
	}

	public String getWriteMetadataAsString() {
		return treeMapToString(writeMetadata);
	}

	public String getReadMetadataAsString() {
		return treeMapToString(readMetadata);
	}

	public String treeMapToString(TreeMap<String, ServerNode> map) {
		StringBuilder stb = new StringBuilder();
		for (Map.Entry<String, ServerNode> entry : map.entrySet()) {
			ServerNode node = entry.getValue();
			String[] nodeHashRange = node.getHashRange();
			String nodeAddr = node.getHost();
			String nodePort = Integer.toString(node.getPort());
			stb.append(nodeHashRange[0])
					.append(",")
					.append(nodeHashRange[1])
					.append(",")
					.append(nodeAddr)
					.append(":")
					.append(nodePort)
					.append(";");
		}
		return stb.toString();
	}

	public void updateMetadataAndCoordinatorKnowledge(TreeMap<String, ServerNode> newMetadata) {
		this.writeMetadata = newMetadata;

		if (writeMetadata.size() == 1) {
//			coordinator1_IP = null;
//			coordinator1_Port = -1;
//			coordinator2_IP = null;
//			coordinator2_Port = -1;
//			logger.info("Only one server in the system, no replication.");
			updateCoordinator1(null, -1);
			updateCoordinator2(null, -1);
			return;
		}

		Map.Entry<String, ServerNode> coordinator1 = writeMetadata.lowerEntry(HashValue);
		if (coordinator1 == null) {
			coordinator1 = writeMetadata.lastEntry();
		}
//		logger.debug("checking update for coordinator1...");
		updateCoordinator1(coordinator1.getValue().getHost(), coordinator1.getValue().getPort());

		if (writeMetadata.size() == 2) {
//			coordinator2_IP = null;
//			coordinator2_Port = -1;
			logger.info("Only two servers in the system, just one replica.");
			updateCoordinator2(null, -1);
			return;
		}

		Map.Entry<String, ServerNode> coordinator2 = writeMetadata.lowerEntry(coordinator1.getKey());
		if (coordinator2 == null) {
			coordinator2 = writeMetadata.lastEntry();
		}
//		logger.debug("checking update for coordinator2...");
		updateCoordinator2(coordinator2.getValue().getHost(), coordinator2.getValue().getPort());

		logger.info("WriteMetadata updated");

//		readRangeFrom = writeMetadata.lowerKey(coordinator2.getKey());
	}

	public void updateCoordinator1(String coordinator1_IP, int coordinator1_Port) {
//		System.out.println(port+": Compare Previous coordinator1: " + this.coordinator1_Port +" with new coordinator "+ coordinator1_Port); //DEBUG
		if((!Objects.equals(this.coordinator1_IP, coordinator1_IP)) || (this.coordinator1_Port != coordinator1_Port)) {
//			logger.debug("Compare Previous coordinator1: " + this.coordinator1_IP +" with new coordinator "+ coordinator1_IP);
			this.coordinator1_IP = coordinator1_IP;
			this.coordinator1_Port = coordinator1_Port;
			if(coordinator1 != null && !coordinator1.getCoordinator().isClosed()) {
//				System.out.println(port+": close coordinator1"); //DEBUG
				coordinator1.closeConnection();
			}
			if(coordinator1_IP != null && coordinator1_Port != -1) {
//				if(!Objects.equals(coordinator2_IP, coordinator1_IP) || coordinator2_Port != coordinator1_Port) {
//					System.out.println(port+": Set Coordinator1 as "+coordinator1_Port); //DEBUG
					logger.info("Set Coordinator1 as "+coordinator1_IP+" "+coordinator1_Port);
					coordinator1 = new CoordinatorConnection(this, coordinator1_IP, coordinator1_Port);
//					logger.debug("Connected to Coordinator1");
					coordinator1.register("replica1");
//					logger.debug("Register accomplished");
					coordinator1.start();
					try {
						coordinator1.update();
					} catch (IOException e) {
						logger.error("failed to update", e);
					}
//				}
            }
		}
	}

	public void updateCoordinator2(String coordinator2_IP, int coordinator2_Port) {
//		logger.debug("Compare Previous coordinator2: " + this.coordinator2_Port +" with new coordinator "+ coordinator2_Port);
		if((!Objects.equals(this.coordinator2_IP, coordinator2_IP)) || (this.coordinator2_Port != coordinator2_Port)) {
			this.coordinator2_IP = coordinator2_IP;
			this.coordinator2_Port = coordinator2_Port;
			if(coordinator2 != null && !coordinator2.getCoordinator().isClosed()) {
				coordinator2.closeConnection();
			}
			if(coordinator2_IP != null & coordinator2_Port != -1) {
//				if(!Objects.equals(coordinator2_IP, coordinator1_IP) || coordinator2_Port != coordinator1_Port) {
					logger.info("Set Coordinator2 as " + coordinator2_IP + " " + coordinator2_Port);
					coordinator2 = new CoordinatorConnection(this, coordinator2_IP, coordinator2_Port);
					logger.debug("Connected to Coordinator2");
					coordinator2.register("replica2");
					logger.debug("Register accomplished");
					coordinator2.start();
					try {
						coordinator2.update();
					} catch (IOException e) {
						logger.error("failed to update", e);
					}
//				}
            }
		}
	}

	public void updateReadMetadata(TreeMap<String, ServerNode> readMetadata) {
		this.readMetadata = readMetadata;
		ServerNode node = readMetadata.get(HashValue);
		readRangeFrom = node.getHashRange()[0];
		logger.info("ReadMetadata updated");
	}

	public void closeServer() {
		serverOpened = false;
	}
	public boolean isServerOpened() {
		return serverOpened;
	}


	public boolean isServerWriteLock() {
		return serverWriteLock;
	}

	public void openServer() {
		serverOpened = true;
	}

	public void lock() {
		logger.info("Server locked");
		serverWriteLock = true;
	}

	public void unlock() {
		logger.info("Server unlocked");
		serverWriteLock = false;
	}

	@Override
	public void run() {
		try {
			InetAddress inetAddress = InetAddress.getByName(bindAddr);
			serverSocket = new ServerSocket(port, 50, inetAddress);
			logger.info("Server started on port " + port);
			this.serverReg = new ServerRegister(this.getHostname() + ":" + this.getPort());
			new Thread(serverReg).start();
			running = true;

			while (running) {
                Socket clientSocket = null;
                try {
                    clientSocket = serverSocket.accept();
                    logger.info("New connection from " + clientSocket.getInetAddress());
                    InputStream is = clientSocket.getInputStream();
                    OutputStream os = clientSocket.getOutputStream();
                    // read msg
                    clientSocket.setSoTimeout(50);
					byte[] bytes = new byte[1024];
					int len = is.read(bytes);
					if(len == -1) {
						continue;
					}
					String tmp = new String(bytes, 0, len);
					String[] msgs = tmp.split("\\s+");
                    if (msgs[0].equals("REGISTER")) {
                        if (msgs[1].equals("client")) {
                            // Handle client connection in a new thread
							clientSocket.setSoTimeout(0);
                            ClientConnection clientConnection = new ClientConnection(clientSocket, this);
                            new Thread(clientConnection).start();
                            clientConnections.add(clientConnection);
                        } else if (msgs[1].equals("transfer")) {
							clientSocket.setSoTimeout(0);
                            new IncomingTransfer(this, clientSocket);
                        } else if (msgs[1].equals("replica1")) {
							clientSocket.setSoTimeout(0);
                            replicas[0] = new ReplicaConnection(this, clientSocket, prevNodeHashValue, HashValue);
                        } else if (msgs[1].equals("replica2")) {
							clientSocket.setSoTimeout(0);
                            replicas[1] = new ReplicaConnection(this, clientSocket, prevNodeHashValue, HashValue);
                        }
                        os.write("REGISTER_SUCCESS".getBytes());
						logger.info("send REGISTER_SUCCESS acknowledgement to "+clientSocket.getInetAddress());
                    }
                } catch (SocketTimeoutException ex) {
					clientSocket.setSoTimeout(0);
                    ClientConnection clientConnection = new ClientConnection(clientSocket, this);
                    new Thread(clientConnection).start();
                    clientConnections.add(clientConnection);
                } catch (IOException e) {
                    if (!serverSocket.isClosed()) logger.error("Error accepting client connection: ", e);
                }
            }
		} catch (IOException e) {
			logger.error("Error starting server: ", e);
		}
	}


	@Override
	public void kill() {
//		ECS.closeNotify();
//		logger.info("KVServer: going to close down");
		running = false;
		dbDriver.disconnect();
        try {
			if(serverSocket != null) {
				serverSocket.close();
			}
        } catch (IOException e) {
			logger.info("Server socket closed.");
        }
		logger.info("Server shutdown.");
    }

	@Override
	public void close() {
		if(ECS != null) {
			ECS.closeNotify();
		}
		logger.info("KVServer: going to close down");
		running = false;
		dbDriver.disconnect();
		try {
			for(ClientConnection connection: clientConnections) {
				connection.setRunning(false);
			}
			logger.info("ClientConnection sessions closed.");
			if(ECS != null) {
				ECS.close();
				logger.info("Server to ECS connection closed");
			}
			if(coordinator1 != null && !coordinator1.getCoordinator().isClosed()) {
				coordinator1.closeConnection();
			}
			if(coordinator2 != null && !coordinator2.getCoordinator().isClosed()) {
				coordinator2.closeConnection();
			}
            try {
                serverReg.close();
            } catch (InterruptedException | RuntimeException e) {
                logger.error(e);
            }
			if (serverSocket != null) {
				serverSocket.close();
				logger.info("Server socket closed.");
			}
		} catch (IOException e) {
			logger.error("Error closing server socket: ", e);
		}
	}

	public void setECS(ECSConnection ECS) {
		this.ECS = ECS;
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
		int port = 50000;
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
				server.close();
			}
		});
	}

	public void printDB() {
		dbDriver.showAll().forEach((System.out::println));
	}
}
