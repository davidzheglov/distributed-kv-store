package app_kvECS;

import java.util.Map;
import java.util.Collection;

import ecs.ECSNode;
import ecs.IECSNode;

public interface IECSClient {

    /**
     * add node
     */
    public IECSNode addNode(ECSNode node);

    /**
     * Remove node
     */
    public boolean removeNode(ECSNode node);

    /**
     * Get a map of all nodes
     */
    public Map<String, ECSNode> getNodes();

    /**
     * Get the specific node responsible for the given key
     */
    public IECSNode getNodeByKey(String Key);
}
