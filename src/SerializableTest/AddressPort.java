package SerializableTest;

public class AddressPort implements IAddressPort {
    private String address;
    private int port;

    public AddressPort(String address, int port) {
        this.address = address;
        this.port = port;
    }

    @Override
    public String getAddress() {
        return address;
    }

    @Override
    public int getPort() {
        return port;
    }
}
