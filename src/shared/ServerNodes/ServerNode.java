package shared.ServerNodes;

public class ServerNode {
    private String[] hashRange; // 0: rangeFrom (prev/prevprevHashValue), 1: rangeTo: hashValue
    private String host;
    private int port;

    public ServerNode(String hashRangeStart, String hashRangeEnd, String host, int port) {
        this.hashRange = new String[]{hashRangeStart, hashRangeEnd};
        this.host = host;
        this.port = port;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public String[] getHashRange() {
        return hashRange;
    }
}
