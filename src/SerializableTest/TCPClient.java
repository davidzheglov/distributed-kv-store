package SerializableTest;

import java.io.*;
import java.net.Socket;

public class TCPClient {
    public static void main(String[] args) throws Exception{
        Socket socket = new Socket("127.0.0.1", 8080);
        ObjectInputStream is = new ObjectInputStream(socket.getInputStream());
        ObjectOutputStream os = new ObjectOutputStream(socket.getOutputStream());
        Metadata m = new Metadata();
        AddressPort addr = new AddressPort("127.0.0.1", 8080);
        m.metadata.put("1", addr);
        m.writeExternal(os);
        System.out.println("sended");
        socket.close();
    }
}
