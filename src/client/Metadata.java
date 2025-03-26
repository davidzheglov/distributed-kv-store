package client;

import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

public class Metadata implements IMetadata {
//    Path metadataFilePath = Path.of("src/client/metadata.txt");
    TreeMap<String, IAddressPort> metadata;

    public TreeMap<String, IAddressPort> getMetadata() {
        return metadata;
    }

    public void setMetadata(TreeMap<String, IAddressPort> metadata) {
        this.metadata = metadata;
    }

    @Override
    public IAddressPort getAddressAndPort(String hashKey) {
        if (metadata == null) {
            return null;
        } else {
            Map.Entry<String, IAddressPort> val = metadata.higherEntry(hashKey);
            if (val == null) {
                return metadata.firstEntry().getValue();
            } else {
                return val.getValue();
            }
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
