package shared.messages;

import java.io.Serializable;

public class KVMessageImpl implements KVMessage, Serializable {
    private StatusType status;
    private String key;
    private String value;
    private int version;
    public KVMessageImpl(StatusType status, String key, String value) {
        this.status = status;
        this.key = key;
        this.value = value;
    }


    public KVMessageImpl(StatusType status, String key)
    {
        this.status = status;
        this.key = key;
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


}