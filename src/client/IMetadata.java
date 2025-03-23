package client;

import java.io.Externalizable;
import java.io.IOException;
import java.io.ObjectOutput;
import java.nio.file.Path;

public interface IMetadata extends Externalizable {
    IAddressPort getAddressAndPort(String hashKey);
}
