package SerializableTest;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;

public class TCPServer {
    public static void main(String[] args) throws Exception{
        ServerSocket server = new ServerSocket(8080);
        boolean running = true;
        while(running){
            Socket socket = server.accept();
            ObjectInputStream is = new ObjectInputStream(socket.getInputStream());
            ObjectOutputStream os = new ObjectOutputStream(socket.getOutputStream());
            Metadata m = new Metadata();
            m.readExternal(is);
            assert (m.metadata.get("1").getPort() == 8080);
            System.out.println("pass");
        }
    }
}
