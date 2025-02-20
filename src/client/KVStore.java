package client;

import app_kvClient.IKVClient;
import app_kvClient.KVClient;
import org.apache.log4j.Logger;
import shared.messages.KVMessage;
import shared.messages.KVMessageImpl;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.util.HashSet;
import java.util.Set;

/**
 * TODO: log4j
 */
public class KVStore extends Thread implements KVCommInterface {
	private static Logger logger = Logger.getRootLogger();

	private String address;
	private int port;
	private Socket clientSocket;
	private InputStream input;
	private OutputStream output;

	/**
	 * Initialize KVStore with address and port of KVServer
	 * @param address the address of the KVServer
	 * @param port the port of the KVServer
	 */
	public KVStore(String address, int port) {
		// TODO Auto-generated method stub
		this.address = address;
		this.port = port;
	}

	@Override
	public void connect() throws IOException {
		// TODO Auto-generated method stub
		if(clientSocket == null) {
			clientSocket = new Socket(address, port);
			input = clientSocket.getInputStream();
			output = clientSocket.getOutputStream();
		}
		else {
			System.out.println("A connection is running, stop the connection first before establishing another connection");
		}
	}

	@Override
	public void disconnect() {
		// TODO Auto-generated method stub
        try {
			if(clientSocket != null){
				clientSocket.close();
				input.close();
				output.close();
				clientSocket = null;
			}
			else {
				System.out.println("No connection is made yet");
			}
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

	@Override
	public KVMessage put(String key, String value) throws Exception {
		// TODO Auto-generated method stub
		String msg = "PUT "+key+" "+value;
		sendMessage(msg);
		return KVMessageImpl.toKVMessage(input);
	}

	@Override
	public KVMessage get(String key) throws Exception {
		// TODO Auto-generated method stub
		String msg = "GET "+key;
		sendMessage(msg);
		return KVMessageImpl.toKVMessage(input);
	}

	public void sendMessage(String msg) throws IOException {
		output.write(msg.getBytes());
		output.flush();
		logger.info("SEND \t<"
				+ clientSocket.getInetAddress().getHostAddress() + ":"
				+ clientSocket.getPort() + ">: '"
				+ msg +"'");
	}
}
