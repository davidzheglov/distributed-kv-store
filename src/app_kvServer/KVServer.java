package app_kvServer;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import org.apache.log4j.*;
import shared.messages.KVMessage;

/**
 * TODO: update, delete logic in putKV() method
 * TODO: log4j
 * TODO: synchronization for multiple clients?
 * TODO: stop the connection as the Server close?
 * TODO: find better way to store Key-Value pairs
 */
public class KVServer extends Thread implements IKVServer {
	private static Logger logger = Logger.getRootLogger();

	private int port;
	private int cacheSize;
	private String strategy;
	private ServerSocket serverSocket;
	private boolean running;
	private Path path = Paths.get("src\\app_kvServer\\KVDB.txt");
	// may add a set of clientConnection to listen, close them when closing the server

	private Cache cache;
	/**
	 * Start KV Server at given port
	 * @param port given port for storage server to operate
	 * @param cacheSize specifies how many key-value pairs the server is allowed
	 *           to keep in-memory
	 * @param strategy specifies the cache replacement strategy in case the cache
	 *           is full and there is a GET- or PUT-request on a key that is
	 *           currently not contained in the cache. Options are "FIFO", "LRU",
	 *           and "LFU".
	 */
	public KVServer(int port, int cacheSize, String strategy) {
		// TODO Auto-generated method stub
		this.port = port;
		this.cacheSize = cacheSize;
		this.strategy = strategy;
		cache = new Cache(cacheSize, strategy);
		this.start();
	}
	
	@Override
	public int getPort(){
		// TODO Auto-generated method stub
		return port;
	}

	@Override
    public String getHostname(){
		// TODO Auto-generated method stub
		return serverSocket.getInetAddress().getHostName();
	}

	@Override
    public CacheStrategy getCacheStrategy(){
		// TODO Auto-generated method stub
		return CacheStrategy.valueOf(strategy);
	}

	@Override
    public int getCacheSize(){
		// TODO Auto-generated method stub
		return cacheSize;
	}

	@Override
    public boolean inStorage(String key) {
		// TODO Auto-generated method stub
        try {
            BufferedReader reader = Files.newBufferedReader(path, Charset.defaultCharset());
			String line;
			while((line = reader.readLine()) != null) {
				String[] KVPair = line.split("\\s+");
				if(key.equals(KVPair[0])) {
					return true;
				}
			}
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        return false;
	}

	@Override
    public boolean inCache(String key){
		// TODO Auto-generated method stub
		return cache.get(key) != null;
	}

	@Override
    public String getKV(String key) throws Exception{
		// TODO Auto-generated method stub
		if(inCache(key)) {
			return cache.get(key);
		}
		try {
			BufferedReader reader = Files.newBufferedReader(path, Charset.defaultCharset());
			String line;
			while((line = reader.readLine()) != null) {
				String[] KVPair = line.split("\\s+");
				if(key.equals(KVPair[0])) {
					cache.put(KVPair[0], KVPair[1]);
					return KVPair[1];
				}
			}
		} catch (IOException e) {
			throw new RuntimeException(e);
		}
		return null;
	}

	@Override
    public void putKV(String key, String value) throws Exception{
		// TODO Auto-generated method stub
		cache.put(key, value);
		BufferedWriter writer;
		if(!inStorage(key)) {
			writer = Files.newBufferedWriter(path, Charset.defaultCharset(), StandardOpenOption.APPEND);
			writer.write(key+" "+value);
			writer.newLine();
		}
		else {
			BufferedReader reader = Files.newBufferedReader(path, Charset.defaultCharset());
			ArrayList<String> lines = new ArrayList<>();
			String line;
			while((line = reader.readLine()) != null) {
				String[] KVPair = line.split("\\s+");
				if(KVPair[0].equals(key)){
					if(value.equals("null")){
						continue;
					}
					else {
						line = key+" "+value;
					}
				}
				lines.add(line);
			}
			writer = Files.newBufferedWriter(path, Charset.defaultCharset());
			for (int i = 0; i < lines.size(); i++) {
				writer.write(lines.get(i));
				writer.newLine();
			}
		}
		writer.close();
	}

	@Override
    public void clearCache(){
		// TODO Auto-generated method stub
		cache.clearAll();
	}

	@Override
    public void clearStorage(){
		// TODO Auto-generated method stub
	}

	@Override
    public void run(){
		// TODO Auto-generated method stub
        try {
            serverSocket = new ServerSocket(port);
			System.out.println("Listening on port " + port);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
		/*
			Closing the server not handled yet, use while(true)
		 */
		running = true;
		Socket clientSocket = null;
        while(running) {
			try {
				// listening on any connection to port, stops the execution when not receiving
				clientSocket = serverSocket.accept();
				// open a thread, pass the received socket for clientConnection class to handle it
				ClientConnection client = new ClientConnection(clientSocket, this);
				new Thread(client).start();
			} catch (IOException ioe) {
				logger.error("Error! Connection could not be established!", ioe);
			}
        }
		kill();
	}

	/*
		Kill/Close, temporarily both handle as closing server
	 */
	@Override
    public void kill(){
		// TODO Auto-generated method stub
		try {
			serverSocket.close();
			running = false;
		} catch (IOException e) {
			throw new RuntimeException(e);
		}
	}

	@Override
    public void close(){
		// TODO Auto-generated method stub
		try {
			serverSocket.close();
			running = false;
		} catch (IOException e) {
			throw new RuntimeException(e);
		}
    }

	public static void main(String[] args) {
		KVServer server = new KVServer(50000, 10, "FIFO");
	}
}
