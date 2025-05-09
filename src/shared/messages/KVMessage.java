package shared.messages;

public interface KVMessage {

	public enum StatusType {
		GET, 			/* Get - request */
		GET_ERROR, 		/* requested tuple (i.e. value) not found */
		GET_SUCCESS, 	/* requested tuple (i.e. value) found */
		PUT, 			/* Put - request */
		PUT_SUCCESS, 	/* Put - request successful, tuple inserted */
		PUT_UPDATE, 	/* Put - request successful, i.e. value updated */
		PUT_ERROR, 		/* Put - request not successful */
		DELETE_SUCCESS, /* Delete - request successful */
		DELETE_ERROR, 	/* Delete - request successful */
		SERVER_NOT_RESPONSIBLE, /* reply to the client when the server
		is not responsible for the key requested */
		SERVER_WRITE_LOCK, /*  indicates that the storage server is currently
		blocked for write requests due to reallocation of data in case of
		joining or leaving storage servers. However, a server can still serve read requests.*/
		SERVER_STOPPED, /*indicates that currently no requests are processed
		by the server since the whole storage service is initializing.
		Hence, from the client’s perspective, the storage server is stopped for serving requests */
		KEYRANGE,
		KEYRANGE_SUCCESS, /* returns the ranges and their corresponding KVServers*/
		KEYRANGE_READ,
		FAILED,
		REGISTER, // for identify the incoming connection: client/transfer/replica1/replica
		REGISTER_SUCCESS, // ACK
		KEY_EXIST_CHECK, // Client asks server if a key that it wants to subscribe to exists
		KEY_EXISTS, // Server response to client if the key does exist
		KEY_DOES_NOT_EXIST, // Server response to client that the key does not exist
		KEY_EXIST_CHECK_ERROR, // Server response to client that there was an error when checking whether the key exists
		KEY_VALUE_UPDATE_NOTIFICATION, // Server communicates to server that there has been an update of a key-value pair
		SUBSCRIBE_RESPONSE // To notify client of KV update/change
	}

	/**
	 * @return the key that is associated with this message,
	 * 		null if not key is associated.
	 */
	public String getKey();

	/**
	 * @return the value that is associated with this message,
	 * 		null if not value is associated.
	 */
	public String getValue();

	/**
	 * @return a status string that is used to identify request types,
	 * response types and error types associated to the message.
	 */
	public StatusType getStatus();

}

