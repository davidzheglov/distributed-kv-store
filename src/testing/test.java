package testing;

import app_kvServer.KVServer;
import client.KVStore;
import shared.messages.KVMessage;

public class test {
    public static void main(String[] args) {
        new KVServer(50000, 10, "FIFO");
        KVStore kvClient = new KVStore("localhost", 50000);
        try {
            kvClient.connect();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        String key = "foo2";
        String value = "bar2";
        KVMessage response;
        try {
            response = kvClient.put(key, value);
            System.out.println(response.getStatus());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
