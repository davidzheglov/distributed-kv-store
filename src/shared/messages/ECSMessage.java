package shared.messages;

import java.io.IOException;
import java.io.InputStream;

public class ECSMessage implements IECSMessage {
    private Status_ECS_Type messageType; // Type of the message (e.g., INIT, TRANSFER, SUCCESS)
    private String metadata;             // Metadata for INIT or UPDATE_METADATA commands
    private String startHash;            // Start of the hash range for TRANSFER commands
    private String endHash;              // End of the hash range for TRANSFER commands
    private String destinationServer;    // Destination server for TRANSFER commands
    private String details;              // Additional details for SUCCESS responses
    private String errorMessage;         // Error message for FAILURE responses

    // Constructor for commands
    public ECSMessage(Status_ECS_Type messageType, String metadata, String startHash, String endHash, String destinationServer) {
        this.messageType = messageType;
        this.metadata = metadata;
        this.startHash = startHash;
        this.endHash = endHash;
        this.destinationServer = destinationServer;
    }

    // Constructor for responses
    public ECSMessage(Status_ECS_Type messageType, String details, String errorMessage) {
        this.messageType = messageType;
        this.details = details;
        this.errorMessage = errorMessage;
    }

    // Getters and Setters
    public Status_ECS_Type getMessageType() {
        return messageType;
    }

    public String getMetadata() {
        return metadata;
    }

    public String getStartHash() {
        return startHash;
    }

    public String getEndHash() {
        return endHash;
    }

    public String getDestinationServer() {
        return destinationServer;
    }

    public String getDetails() {
        return details;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    /**
     * Deserializes an ECSMessage from an InputStream.
     *
     * @param input The InputStream to read from.
     * @return The deserialized ECSMessage.
     * @throws IOException If an I/O error occurs or the stream ends unexpectedly.
     */
    public static ECSMessage fromInputStream(InputStream input) throws IOException {
        byte[] bytes = new byte[1024];
        int len = input.read(bytes);
        if (len == -1) {
            throw new IOException("End of stream reached, no data read");
        }
        String tmp = new String(bytes, 0, len).trim();
        String[] parts = tmp.split("\\s+", 6); // Split into at most 6 parts

        // Extract message type
        Status_ECS_Type messageType;
        try {
            messageType = Status_ECS_Type.valueOf(parts[0].toUpperCase());
        } catch (IllegalArgumentException e) {
            messageType = Status_ECS_Type.FAILURE;
        }

        // Extract fields based on message type
        switch (messageType) {
            case INIT:
            case UPDATE_METADATA:
                return new ECSMessage(messageType, parts.length > 1 ? parts[1] : null, null, null, null);
            case TRANSFER:
                return new ECSMessage(messageType, null, parts.length > 1 ? parts[1] : null,
                        parts.length > 2 ? parts[2] : null, parts.length > 3 ? parts[3] : null);
            case SUCCESS:
                return new ECSMessage(messageType, parts.length > 1 ? parts[1] : null, null);
            case FAILURE:
                return new ECSMessage(messageType, null, parts.length > 1 ? parts[1] : null);
            default:
                return new ECSMessage(messageType, null, null, null, null);
        }
    }

    /**
     * Serializes the ECSMessage to a string.
     *
     * @return The serialized string representation of the message.
     */
    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(messageType);

        switch (messageType) {
            case INIT:
            case UPDATE_METADATA:
                if (metadata != null) {
                    sb.append(" ").append(metadata);
                }
                break;
            case TRANSFER:
                if (startHash != null && endHash != null && destinationServer != null) {
                    sb.append(" ").append(startHash)
                            .append(" ").append(endHash)
                            .append(" ").append(destinationServer);
                }
                break;
            case SUCCESS:
                if (details != null) {
                    sb.append(" ").append(details);
                }
                break;
            case FAILURE:
                if (errorMessage != null) {
                    sb.append(" ").append(errorMessage);
                }
                break;
            default:
                break;
        }

        return sb.toString();
    }
}
