package app_kvServer;

import java.util.Base64;

public class Base64String implements StorageFormat {

    @Override
    public String encodeFromBytes(byte[] src) {
        return Base64.getEncoder().encodeToString(src);
    }

    @Override
    public byte[] decodeToBytes(String src) {
        return Base64.getDecoder().decode(src);
    }
}
