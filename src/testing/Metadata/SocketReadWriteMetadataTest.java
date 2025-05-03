package testing.Metadata;

import client.AddressPort;
import client.IAddressPort;
import client.Metadata;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;

import static org.junit.Assert.assertEquals;

public class SocketReadWriteMetadataTest {

    Metadata metadata = null;
    String serverAddress = "localhost";
    int serverPort = 50000;
    Socket socket = null;
    ObjectOutputStream socketObjectOutputStream = null;
    ObjectInputStream socketObjectInputStream = null;
    Thread serverThread = null;
    boolean running = true;


    @Before
    public void setUp() {
        metadata = new Metadata();
        serverThread = new Thread(new TCPServer());
    }

    @After
    public void tearDown() {
        running = false;
        try {
            socketObjectInputStream.close();
            socketObjectOutputStream.close();
            socket.close();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        try {
            serverThread.join();
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }

    @Test
    public void readAndWriteMetadataToSocket() {
        IAddressPort throwawayAddressAndPort = new AddressPort("localhost", 40000);
        IAddressPort expectedAddressAndPort = new AddressPort("localhost", 50000);
        metadata.addServerAtHashWithAddressAndPort("hashKey", throwawayAddressAndPort);
        metadata.addServerAtHashWithAddressAndPort("hashKey2", expectedAddressAndPort);

        Metadata newMetadata = new Metadata();

        serverThread.start();

        try {
            socket = new Socket(serverAddress, serverPort);

            socketObjectOutputStream = new ObjectOutputStream(socket.getOutputStream());
            socketObjectInputStream = new ObjectInputStream(socket.getInputStream());

            socketObjectOutputStream.writeObject(metadata);
            newMetadata = (Metadata) socketObjectInputStream.readObject();
        } catch (IOException | ClassNotFoundException e) {
            throw new RuntimeException(e);
        }

        IAddressPort actualAddressAndPort = newMetadata.getAddressAndPort("hashKey");

        assertEquals(expectedAddressAndPort.getAddress(), actualAddressAndPort.getAddress());
        assertEquals(expectedAddressAndPort.getPort(), actualAddressAndPort.getPort());
    }

    public class TCPServer implements Runnable {
        ServerSocket server = null;
        Socket socket = null;
        ObjectOutputStream socketObjectOutputStream = null;
        ObjectInputStream socketObjectInputStream = null;

        public void run() {
            try {
                server = new ServerSocket(serverPort);

                while (running) {
                    socket = server.accept();
                    socketObjectInputStream = new ObjectInputStream(socket.getInputStream());
                    socketObjectOutputStream = new ObjectOutputStream(socket.getOutputStream());

                    Metadata tempMetadata = (Metadata) socketObjectInputStream.readObject();
                    socketObjectOutputStream.writeObject(tempMetadata);

                    closeIOStreams();
                    closeSockets();
                }
            } catch (IOException | ClassNotFoundException e) {
                e.printStackTrace();
            } finally {
                closeIOStreams();
                closeSockets();
            }
        }

        public void closeSockets() {
            try {
                socket.close();
                server.close();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }

        public void closeIOStreams() {
            try {
                socketObjectOutputStream.close();
                socketObjectInputStream.close();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }
}