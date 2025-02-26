package app_kvServer;

public interface IDatabaseDriver {

    /**
     * Finds value associated with given key argument
     * @return string associated with key, null if no such key-value pair exists
     */
    String findKey(String key) throws Exception;

    /**
     * Stores a given key-value pair on the drive
     */
    Boolean storeKeyValue(String key, String value) throws Exception;
}
