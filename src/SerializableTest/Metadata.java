package SerializableTest;

import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.util.Map;
import java.util.TreeMap;

public class Metadata implements IMetadata {
//    Path metadataFilePath = Path.of("src/client/metadata.txt");
    public TreeMap<String, IAddressPort> metadata;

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
        System.out.println("sending");
        out.writeObject(metadata);
    }

    /**
     * @param in the stream to read data from in order to restore the object
     * @throws IOException
     * @throws ClassNotFoundException
     */
    @Override
    public void readExternal(ObjectInput in) throws IOException, ClassNotFoundException {
        System.out.println("Reading...");
        metadata = (TreeMap<String, IAddressPort>) in.readObject();
    }
}
