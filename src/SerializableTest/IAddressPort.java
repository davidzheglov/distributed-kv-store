package SerializableTest;

import java.io.Serializable;

public interface IAddressPort extends Serializable {
    String getAddress();
    int getPort();
}
