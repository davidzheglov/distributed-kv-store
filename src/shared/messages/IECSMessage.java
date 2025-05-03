package shared.messages;


public interface IECSMessage {
    public enum Status_ECS_Type {
        // Commands from ECS to KVServer
        INIT,               // Initialize a new server
        // ACTIVATE,           // Activate a server
        // DEACTIVATE,         // Deactivate a server
        TRANSFER,           // Transfer data between servers
//        UPDATE_METADATA,    // Update metadata of a server
        LOCK,               // Lock a server for writes
        UNLOCK,             // Unlock a server
        KEYRANGE_UPDATE, //ecs sent the key range to the server
        KEYRANGE_READ_UPDATE,
//        SETUP_INCOMING,
        CLOSE_CONFIRM,      // Permit server to close down

        // Responses from KVServer to ECS
        SUCCESS,            // Command executed successfully
        FAILURE,            // Command failed
        CONNECT,            // Send Server's port, CONNECT <server address> <server port>
        TRANSFER_COMPLETE,  // Data transfer completed
//        METADATA_UPDATED,   // Metadata updated successfully
        SERVER_STOPPED,     // Server has been stopped
        SERVER_LOCKED,      // Server has been locked
        SERVER_UNLOCKED,     // Server has been unlocked
        CLOSE,               // Tell ECS that it is going to close
        KEYRANGE,            // request for write(put) metadata
        KEYRANGE_READ,       // request for read(get) metadata
//        SETUP_SUCCESS
    }
}