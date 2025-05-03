package SerializableTest;

import java.io.Externalizable;

public interface IMetadata extends Externalizable {
    IAddressPort getAddressAndPort(String hashKey);
}
