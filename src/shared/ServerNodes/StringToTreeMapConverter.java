package shared.ServerNodes;

import java.util.TreeMap;

public class StringToTreeMapConverter {
    static TreeMap<String, ServerNode> nodes;

    public static TreeMap<String, ServerNode> convert(String string) {
        nodes = new TreeMap<>();
        String[] nodeStrings = string.split(";");
        for (String nodeString : nodeStrings) {
            if (nodeString.isEmpty()) {
                continue;
            }

            String[] nodeParts = nodeString.split(",");

            String key = nodeParts[1];
            String hashRangeStart = nodeParts[0];
            String hashRangeEnd = nodeParts[1];

            String[] socketParts = nodeParts[2].split(":");
            String host = socketParts[0];
            int port = Integer.parseInt(socketParts[1]);

            ServerNode serverNode = new ServerNode(hashRangeStart, hashRangeEnd, host, port);

            nodes.put(key, serverNode);
        }
        return nodes;
    }
}
