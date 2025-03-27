package shared.messages;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;

public class KVMessageImpl implements KVMessage, Serializable {
    private StatusType status;
    private String key;
    private String value;
//    private int version;
    public KVMessageImpl(StatusType status, String key, String value) {
        this.status = status;
        this.key = key;
        this.value = value;
    }


    public KVMessageImpl(StatusType status, String key) {
        this.status = status;
        this.key = key;
    }

    public KVMessageImpl(StatusType status) {
        this.status = status;
    }

    public StatusType getStatus() {
        return this.status;
    }
    public String getKey() {
        return this.key;
    }
    public String getValue() {
        return this.value;
    }

    public static KVMessage toKVMessage(InputStream input) throws IOException {
        byte[] bytes = new byte[1024];
        int len = input.read(bytes);
        if(len == -1) {
            return null;
//            throw new IOException("End of stream reached, no data read");
        }
        String tmp = new String(bytes, 0, len);
        String[] msgs = tmp.split("\\s+");
        StatusType status;
        try {
            status = StatusType.valueOf(msgs[0].toUpperCase());
        } catch (IllegalArgumentException e) {
            status = StatusType.FAILED;
        }
        String key = (msgs.length >= 2)? msgs[1] : "null";
        StringBuilder value = new StringBuilder((msgs.length >= 3) ? msgs[2] : "null");
        for (int i = 3; i < msgs.length; i++) {
            value.append(" ");
            value.append(msgs[i]);
        }
        return new KVMessageImpl(status, key, value.toString());
    }

    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(status);
        if(key != null && !key.equals("null")) {
            sb.append(" ").append(key);
        }
        if(value != null && !value.equals("null")) {
            sb.append(" ").append(value);
        }
        return sb.toString();
    }
}