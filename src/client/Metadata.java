package client;

import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import org.apache.log4j.Logger;

public class Metadata implements IMetadata {
//    Path metadataFilePath = Path.of("src/client/metadata.txt");
    private Logger logger = Logger.getRootLogger();
    private TreeMap<String, IAddressPort> metadata;

    public Metadata() {
        metadata = new TreeMap<>();
    }

    public void addServerAtHashWithAddressAndPort(String hashKey, IAddressPort AddressAndPort) {
        try {
            metadata.put(hashKey, AddressAndPort);
        } catch (Exception e) {
            logger.error("Error adding server to metadata", e);
        }
    }

    @Override
    public IAddressPort getAddressAndPort(String hashKey) {
        Map.Entry<String, IAddressPort> serverAtSuccessorHash = metadata.higherEntry(hashKey);
        if (serverAtSuccessorHash == null) {
            return metadata.firstEntry().getValue();
        } else {
            return serverAtSuccessorHash.getValue();
        }
    }

    /**
     * @param out the stream to write the object to
     * @throws IOException
     */
    @Override
    public void writeExternal(ObjectOutput out) throws IOException {
        out.writeObject(metadata);
    }

    /**
     * @param in the stream to read data from in order to restore the object
     * @throws IOException
     * @throws ClassNotFoundException
     */
    @Override
    public void readExternal(ObjectInput in) throws IOException, ClassNotFoundException {
        metadata = (TreeMap<String, IAddressPort>) in.readObject();
    }
}
