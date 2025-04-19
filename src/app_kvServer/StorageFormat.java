package app_kvServer;

public interface StorageFormat {

    /*
     * Encode bytes to the format that is persisted on the disk
     */
    public String encodeFromBytes(byte[] x);

    public byte[] decodeToBytes(String x);
}
