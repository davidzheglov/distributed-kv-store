package testing.Metadata;

import client.AddressPort;
import client.IAddressPort;
import client.Metadata;
import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

public class SimplePutGetMetadataTest {

    Metadata metadata = null;
    @Before
    public void setUp() {
        metadata = new Metadata();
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
}