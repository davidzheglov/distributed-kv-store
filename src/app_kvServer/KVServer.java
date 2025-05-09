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
	private String ip;
	private int port;
	private int cacheSize;
	private String strategy;
	private ServerSocket serverSocket;
	private boolean running;
	private boolean closing = false;
	private static Path dbdir = Paths.get("src/app_kvServer");
	private DatabaseDriver dbDriver;
	private Cache cache;
	private static String bindAddr = "0.0.0.0";

	private Set<ClientConnection> clientConnections;

	private static String ECSAddr = "localhost";
	private static int ECSPort = 8085;
	private static int TRANSFER_PORT = 8081; //reserved for the transfer listening

	private int numVNode = 1;

	public class Vnode {
		private String hashValue = null; // rangeTo
		private String prevNodeHashValue = null; // rangeFrom
		private String readRangeFrom = null;

		public Vnode() { // possible: Constructor

		}

		public Vnode(String hashValue, String prevNodeHashValue) {
			this.hashValue = hashValue;
			this.prevNodeHashValue = prevNodeHashValue;
			this.readRangeFrom = prevNodeHashValue;
		}

		public String getHashValue() {
			return hashValue;
		}

		public String getPrevNodeHashValue() {
			return prevNodeHashValue;
		}

		public String getReadRangeFrom() {
			return readRangeFrom;
		}

		public boolean isInWriteRange(String hashedKey) {
			BigInteger hash = new BigInteger(hashedKey, 16);
			BigInteger rangeFrom = new BigInteger(prevNodeHashValue, 16);
			BigInteger rangeTo = new BigInteger(hashValue, 16);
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

		public boolean isInReadRange(String hashedKey) {
			BigInteger hash = new BigInteger(hashedKey, 16);
			BigInteger rangeFrom = new BigInteger(readRangeFrom, 16);
			BigInteger rangeTo = new BigInteger(hashValue, 16);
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

		public void updateWriteMetadata(TreeMap<String, ServerNode> writeMetadata) {
			if (closing) return;
			ServerNode node = writeMetadata.get(hashValue);
			if (node == null) {
				logger.warn("Cannot find vnode in writeMetadata. Vnodes hashValue: "+hashValue+", writeMetadata: "+writeMetadata);
				return;
			}
			prevNodeHashValue = node.getHashRange()[0];
		}

		public void updateReadMetadata(TreeMap<String, ServerNode> readMetadata) {
			if (closing) return;
			ServerNode node = readMetadata.get(hashValue);
			if (node == null) {
				logger.warn("Cannot find node in readMetadata. Vnode hashValue: "+hashValue+", readMetadata: "+readMetadata);
				return;
			}
			readRangeFrom = node.getHashRange()[0];
		}
	}
	TreeMap<String, Vnode> Vnodes = new TreeMap<>(); // <HashValue, Vnode>

	public TreeMap<String, Vnode> getVnodes() {
		return Vnodes;
	}

	public void initVnodes(String hashValue, String prevNodeHashValue) { //  possible: update the hashValue of existing Vnode, but it will update by broadcast metadata later
		if(Vnodes.get(hashValue) == null) {
			Vnode newNode = new Vnode(hashValue, prevNodeHashValue);
			Vnodes.put(hashValue, newNode);
			logger.info("vnode "+hashValue+" "+prevNodeHashValue+" is added");
		}
	}


	public class ip_port {
		private final String ip;
		private final int port;

		public ip_port(String ip, int port) {
			this.ip = ip;
			this.port = port;
		}

		// Important: Override equals and hashCode
		@Override
		public boolean equals(Object o) {
			if (this == o) return true;
			if (o == null || getClass() != o.getClass()) return false;
			ip_port that = (ip_port) o;
			return port == that.port && ip.equals(that.ip);
		}

		@Override
		public int hashCode() {
			return Objects.hash(ip, port);
		}
	}
	HashMap<ip_port, ServerServerCommunication> servers = new HashMap<>();

	private void connectToServers(String ip, int port) {
		try {
			ip_port ipPort = new ip_port(ip, port);
			if(servers.get(ipPort) != null) {
				return;
			}
			if(Objects.equals(ip, this.ip) && port == this.port) {
				return;
			}
			Socket socket = new Socket(ip, port);
			String connMsg = "REGISTER server "+this.ip + " " + this.port;
			socket.getOutputStream().write(connMsg.getBytes());
			socket.getOutputStream().flush();
			socket.getInputStream().read(new byte[16]); // wait for REGISTER_SUCCESS
			logger.info("KVServer send connection request to KVServer: "+connMsg);
			ServerServerCommunication server = new ServerServerCommunication(this, socket);
			servers.put(ipPort, server);
			addToServers(socket, ip, port);
		} catch (IOException e) {
			throw new RuntimeException(e);
		}
	}
	public void addToServers(Socket socket, String ip, int port) {
		ip_port ipPort = new ip_port(ip, port);
		if(servers.get(ipPort) != null) {
			return;
		}
		if(Objects.equals(ip, this.ip) && port == this.port) {
			return;
		}
		ServerServerCommunication server = new ServerServerCommunication(this, socket);
		server.setIp(ip);
		server.setPort(port);
		servers.put(ipPort, server);
	}


	private ECSConnection ECS;
	private boolean serverOpened = false;
	private boolean serverWriteLock = false;
	private ServerConnection serverConn; // it doesn't always exist =
	// is available only when we have the dataTransfer. it is closed after transfer is completed.
//	private IncomingTransfer incomingTransfer;
	private ServerRegister serverReg;

	private TreeMap<String, ServerNode> writeMetadata;
	private TreeMap<String, ServerNode> readMetadata;

    public KVServer(int port, int cacheSize, String strategy, int VnodeNum) {
        try {
            this.ip = InetAddress.getLocalHost().getHostAddress();
        } catch (UnknownHostException e) {
            throw new RuntimeException(e);
        }
        this.port = port;
		this.cacheSize = cacheSize;
		this.strategy = strategy;
		this.cache = new Cache(cacheSize, strategy); // Initialize cache
		this.numVNode = VnodeNum;
		dbDriver = new DatabaseDriver(dbdir, Integer.toString(port));
        try {
            dbDriver.connect();
        } catch (IOException e) {
			logger.error("Invalid directory: ", e);
            throw new RuntimeException(e);
        }
        ECS = new ECSConnection(this, ECSAddr, ECSPort, ip, port, VnodeNum);
		ECS.connect();
        clientConnections = new HashSet<>();
        this.start();
	}

	public String getIp() {
		return ip;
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

//	public ReplicaConnection[] getReplicas() {
//		return replicas;
//	}
//
//	public CoordinatorConnection getCoordinator1() {
//		return coordinator1;
//	}
//
//	public CoordinatorConnection getCoordinator2() {
//		return coordinator2;
//	}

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

	public boolean isInWriteRange(String key) {
		String hashedKey = HashHelper.toMD5Hash(key);
		for (Map.Entry<String, Vnode> entry : Vnodes.entrySet()) {
			Vnode vnode = entry.getValue();
			if (vnode.isInWriteRange(hashedKey)) {
				return true;
			}
		}
		return false;
	}

	public boolean isInReadRange(String key) {
		String hashedKey = HashHelper.toMD5Hash(key);
		for (Map.Entry<String, Vnode> entry : Vnodes.entrySet()) {
			Vnode vnode = entry.getValue();
			if (vnode.isInReadRange(hashedKey)) {
				return true;
			}
		}
		return false;
	}

	Vnode findResponsibleNode(String hashedKey) {
		Map.Entry<String, Vnode> entry = Vnodes.ceilingEntry(hashedKey);
		Vnode vnode = (entry != null)? entry.getValue() : null;
        if(vnode == null) {
            vnode = Vnodes.firstEntry().getValue();
        }
		return vnode;
	}

	Vnode getNextVnode(Vnode vnode) {
		Map.Entry<String, Vnode> nextEntry = Vnodes.lowerEntry(vnode.getHashValue());
		Vnode nextNode = (nextEntry != null)? nextEntry.getValue() : null;
		if(nextNode == null) {
			nextNode = Vnodes.lastEntry().getValue();
		}
		return nextNode;
	}

	Vnode getPreviousVnode(Vnode vnode) {
		Map.Entry<String, Vnode> nextEntry = Vnodes.lowerEntry(vnode.getHashValue());
		Vnode nextNode = (nextEntry != null)? nextEntry.getValue() : null;
		if(nextNode == null) {
			nextNode = Vnodes.lastEntry().getValue();
		}
		return nextNode;
	}

	ServerNode getNextNode(String hashValue) {
		Map.Entry<String, ServerNode> nextEntry = writeMetadata.higherEntry(hashValue);
		ServerNode nextNode = (nextEntry != null)? nextEntry.getValue() : null;
		if(nextNode == null) {
			nextNode = writeMetadata.firstEntry().getValue();
		}
		return nextNode;
	}

	ServerNode getPreviousNode(String hashValue) {
		Map.Entry<String, ServerNode> nextEntry = writeMetadata.lowerEntry(hashValue);
		ServerNode nextNode = (nextEntry != null)? nextEntry.getValue() : null;
		if(nextNode == null) {
			nextNode = writeMetadata.lastEntry().getValue();
		}
		return nextNode;
	}

	ServerServerCommunication findServerWithIPandPort(String ip, int port) {
		ip_port ipPort = new ip_port(ip, port);
		if(!servers.containsKey(ipPort)) {
			connectToServers(ip, port);
		}
		return servers.get(new ip_port(ip, port));
	}

//	private ServerServerCommunication findResponsibleServer(String key) {
//		Vnode vnode = findResponsibleNode(key);
//		String ip = vnode.getIp();
//		int port = vnode.getPort();
//		return findServerWithIPandPort(ip, port);
//	}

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

//	public String getPrevNodeHashValue() {
//		return prevNodeHashValue;
//	}
//
//	public void setPrevNodeHashValue(String prevNodeHashValue) {
//		this.prevNodeHashValue = prevNodeHashValue;
//	}
//
//	public String getHashValue() {
//		return HashValue;
//	}
//
//	public void setHashValue(String hashValue) {
//		HashValue = hashValue;
//	}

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
					notifyClientsOfKVChange(key, value);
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

	public void notifyClientsOfKVChange(String key, String value) {
		for (ClientConnection clientConnection : clientConnections) {
			clientConnection.notifyClientOfKVChange(key, value);
		}
	}

	public void notifyOtherClientsOfKVChange(ClientConnection originatingClient, String key, String value) {
		for (ClientConnection clientConnection : clientConnections) {
			if (clientConnection != originatingClient) {
				clientConnection.notifyClientOfKVChange(key, value);
			}
		}
	}

	public void notifyServersOfKVChange(String key, String value) {
		servers.forEach((ipPort, serverConn)->{
			serverConn.notifyOfKVChange(key, value);
		});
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

	public void updateWriteMetadata(TreeMap<String, ServerNode> newMetadata) {
		this.writeMetadata = newMetadata;
		Vnodes.forEach((HashValue, vnode) -> vnode.updateWriteMetadata(newMetadata));
		logger.info("WriteMetadata updated");
	}

	public void updateReadMetadata(TreeMap<String, ServerNode> readMetadata) {
		this.readMetadata = readMetadata;
//		ServerNode node = readMetadata.get(HashValue);
//		readRangeFrom = node.getHashRange()[0];
		Vnodes.forEach((HashValue, vnode) -> vnode.updateReadMetadata(readMetadata));
		logger.info("ReadMetadata updated");
		if (Vnodes.size() == numVNode) {
			contactServers();
		}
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

	private ServerNode findCoordinatorNode(String hashedKey) {
		Map.Entry<String, ServerNode> entry = writeMetadata.floorEntry(hashedKey);
		ServerNode node = (entry != null)? entry.getValue() : null;
		if(node == null) {
			node = writeMetadata.lastEntry().getValue();
		}
		return node;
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
//                    clientSocket.setSoTimeout(50);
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
//							clientSocket.setSoTimeout(0);
                            ClientConnection clientConnection = new ClientConnection(clientSocket, this);
                            new Thread(clientConnection).start();
                            clientConnections.add(clientConnection);
                        } else if (msgs[1].equals("transfer")) {
//							clientSocket.setSoTimeout(0);
							new IncomingTransfer(this, clientSocket);
//                        } else if (msgs[1].equals("replica1")) {
//							clientSocket.setSoTimeout(0);
//                            replicas[0] = new ReplicaConnection(this, clientSocket, prevNodeHashValue, HashValue);
//                        } else if (msgs[1].equals("replica2")) {
//							clientSocket.setSoTimeout(0);
//                            replicas[1] = new ReplicaConnection(this, clientSocket, prevNodeHashValue, HashValue);
						} else if (msgs[1].equals("server")) {
							addToServers(clientSocket, msgs[2], Integer.parseInt(msgs[3]));
                        }
                        os.write("REGISTER_SUCCESS".getBytes());
						os.flush();
						logger.info("send REGISTER_SUCCESS acknowledgement to "+clientSocket.getInetAddress());
                    }
//                } catch (SocketTimeoutException ex) {
//					clientSocket.setSoTimeout(0);
//                    ClientConnection clientConnection = new ClientConnection(clientSocket, this);
//                    new Thread(clientConnection).start();
//                    clientConnections.add(clientConnection);
                } catch (IOException e) {
                    if (!serverSocket.isClosed()) logger.error("Error accepting client connection: ", e);
                }
            }
		} catch (IOException e) {
			logger.error("Error starting server: ", e);
		}
	}

	public void contactServers() {
		Vnodes.forEach((hashValue, vnode) -> {
			ServerNode nextNode = getNextNode(vnode.getHashValue());
			if (nextNode != null) {
				connectToServers(nextNode.getHost(), nextNode.getPort());
				ServerNode nextNextNode = getNextNode(nextNode.getHashRange()[1]);
				if (nextNextNode != null) {
					connectToServers(nextNextNode.getHost(), nextNextNode.getPort());
				}
			}
			ServerNode prevNode = getPreviousNode(vnode.getHashValue());
			if(prevNode != null) {
				connectToServers(prevNode.getHost(), prevNode.getPort());
				ServerNode prevPrevNode = getPreviousNode(prevNode.getHashRange()[1]);
				if(prevPrevNode != null) {
					connectToServers(prevPrevNode.getHost(), prevNode.getPort());
				}
			}
		});
	}


	@Override
	public void kill() {
//		ECS.closeNotify();
//		logger.info("KVServer: going to close down");
		closing = true;
		closeServer();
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
		closing = true;
		closeServer();
		if(ECS != null) {
			ECS.closeNotify();
		}
		running = false;
		logger.info("KVServer: going to close down");
		dbDriver.disconnect();
		try {
			if (serverSocket != null) {
				serverSocket.close();
				logger.info("Server socket closed.");
			}
			for(ClientConnection connection: clientConnections) {
				connection.setRunning(false);
			}
			logger.info("ClientConnection sessions closed.");
			if(ECS != null) {
				ECS.close();
				logger.info("Server to ECS connection closed");
			}
			if(servers != null) {
				servers.forEach((ipPort, server)->{
					server.close();
				});
			}
            try {
                serverReg.close();
            } catch (InterruptedException | RuntimeException e) {
                logger.error(e);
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
		int numVNode = 1;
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
			else if (args[i].equals("-v")) {
				i++;
				numVNode = Integer.parseInt(args[i]);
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
		KVServer server = new KVServer(port, 10, "FIFO", numVNode);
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
