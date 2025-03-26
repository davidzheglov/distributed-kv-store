package testing;

import client.AddressPort;
import client.IAddressPort;
import client.Metadata;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

import java.io.*;
import java.nio.file.Path;
import java.nio.file.Paths;


public class MetadataTest {

    Metadata metadata = null;
    Path filePath = null;
    File file = null;
    FileOutputStream fileOutputStream = null;
    FileInputStream fileInputStream = null;
    ObjectOutputStream fileObjectOutputStream = null;
    ObjectInputStream fileObjectInputStream = null;

    @Before
    public void setUp() {
        filePath = Paths.get("metadata.txt");
        file = new File(filePath.toString());
        try {
            file.createNewFile();
        } catch (IOException e) {
            e.printStackTrace();
        }

        metadata = new Metadata();
    }

    @After
    public void tearDown() {
        file.delete();
    }

    @Test
    public void insertAndGetAddressAndPort() {
        IAddressPort throwawayAddressAndPort = new AddressPort("localhost", 40000);
        IAddressPort expectedAddressAndPort = new AddressPort("localhost", 50000);

        metadata.addServerAtHashWithAddressAndPort("hashKey", throwawayAddressAndPort);
        metadata.addServerAtHashWithAddressAndPort("hashKey2", expectedAddressAndPort);
        IAddressPort actualAddressAndPort = metadata.getAddressAndPort("hashKey");

        assertEquals(expectedAddressAndPort.getAddress(), actualAddressAndPort.getAddress());
        assertEquals(expectedAddressAndPort.getPort(), actualAddressAndPort.getPort());
    }

    @Test
    public void readAndWriteMetadataToAFile() {
        IAddressPort throwawayAddressAndPort = new AddressPort("localhost", 40000);
        IAddressPort expectedAddressAndPort = new AddressPort("localhost", 50000);
        metadata.addServerAtHashWithAddressAndPort("hashKey", throwawayAddressAndPort);
        metadata.addServerAtHashWithAddressAndPort("hashKey2", expectedAddressAndPort);

        Metadata newMetadata = new Metadata();

        try {
            fileOutputStream = new FileOutputStream(file);
            fileObjectOutputStream = new ObjectOutputStream(fileOutputStream);
            fileObjectOutputStream.writeObject(metadata);
        } catch (IOException e) {
            e.printStackTrace();
        }

        try {
            fileInputStream = new FileInputStream(file);
            fileObjectInputStream = new ObjectInputStream(fileInputStream);
            newMetadata = (Metadata) fileObjectInputStream.readObject();
        } catch (IOException | ClassNotFoundException e) {
            e.printStackTrace();
        }

        IAddressPort actualAddressAndPort = newMetadata.getAddressAndPort("hashKey");

        assertEquals(expectedAddressAndPort.getAddress(), actualAddressAndPort.getAddress());
        assertEquals(expectedAddressAndPort.getPort(), actualAddressAndPort.getPort());
    }
}