package shared.messages;

import java.io.IOException;
import java.io.InputStream;

/**
 * TODO: Is this the intended implementation?
 */
public class KVMessageImpl implements KVMessage {
    private String key;
    private String value;
    private StatusType status;

    public KVMessageImpl(String key, String value, StatusType status) {
        this.key = key;
        this.value = value;
        this.status = status;
    }

    @Override
    public String getKey() {
        return key;
    }

    @Override
    public String getValue() {
        return value;
    }

    @Override
    public StatusType getStatus() {
        return status;
    }

    public static KVMessage toKVMessage(InputStream input) throws Exception {
        byte[] bytes = new byte[1024];
        int len = input.read(bytes);
        String tmp = new String(bytes, 0, len);
        String[] msgs = tmp.split("\\s+");
        StatusType status = StatusType.valueOf(msgs[0]);
        String key = (msgs.length >= 2)? msgs[1] : "null";
        String value = (msgs.length >= 3)? msgs[2] : "null";
        return new KVMessageImpl(key, value, status);
    }
}