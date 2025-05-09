package shared.messages;

import java.io.IOException;
import java.io.InputStream;

public class ECSMessage implements IECSMessage {
    private Status_ECS_Type messageType; // Type of the message (e.g., INIT, TRANSFER, SUCCESS)
    private String hashValue;             // INIT: hashValue assigned
    private String prevNodeHashValue;     // INIT: range responsible
    private String rangeFrom;
    private String rangeTo;              // start of hashValue for TRANSFER commands, must send till the last element
    private String destinationServer;    // Destination server for TRANSFER commands
    private String details;              // Additional details for SUCCESS responses
    private String errorMessage;         // Error message for FAILURE responses
    private String hostName;            // CONNECT
    private String hostPort;            // CONNECT
    private String VnodeNum;            // Connect

    public ECSMessage(Status_ECS_Type messageType) {
        this.messageType = messageType;
    }
//    // Constructor for TRANSFER command
//    public ECSMessage(Status_ECS_Type messageType, String rangeFrom, String destinationServer) {
//        this.messageType = messageType;
//        this.rangeFrom = rangeFrom;
//        this.destinationServer = destinationServer;
//    }
//
//    // Constructor for responses
//    public ECSMessage(Status_ECS_Type messageType, String details, String errorMessage) {
//        this.messageType = messageType;
//        this.details = details;
//        this.errorMessage = errorMessage;
//    }

    // Getters and Setters
    public Status_ECS_Type getMessageType() {
        return messageType;
    }

    public String getHashValue() {
        return hashValue;
    }

    public String getPrevNodeHashValue() {
        return prevNodeHashValue;
    }

    public String getRangeFrom() {
        return rangeFrom;
    }

    public String getRangeTo() {
        return rangeTo;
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

    public void setDestinationServer(String destinationServer) {
        this.destinationServer = destinationServer;
    }

    public void setDetails(String details) {
        this.details = details;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public void setHashValue(String hashValue) {
        this.hashValue = hashValue;
    }

    public void setPrevNodeHashValue(String prevNodeHashValue) {
        this.prevNodeHashValue = prevNodeHashValue;
    }

    public void setRangeFrom(String rangeFrom) {
        this.rangeFrom = rangeFrom;
    }

    public void setRangeTo(String rangeTo) {
        this.rangeTo = rangeTo;
    }

    public String getHostPort() {
        return hostPort;
    }

    public void setHostPort(String hostPort) {
        this.hostPort = hostPort;
    }

    public String getHostName() {
        return hostName;
    }

    public void setHostName(String hostName) {
        this.hostName = hostName;
    }

    public String getVnodeNum() {
        return VnodeNum;
    }

    public void setVnodeNum(String VnodeNum) {
        this.VnodeNum = VnodeNum;
    }

    /**
     * Deserializes an ECSMessage from an InputStream.
     *
     * @param input The InputStream to read from.
     * @return The deserialized ECSMessage.
     * @throws IOException If an I/O error occurs or the stream ends unexpectedly.
     */
    public static ECSMessage fromInputStream(InputStream input) throws IOException {
        byte[] bytes = new byte[40960];
        int len = input.read(bytes);
        if (len == -1) {
//            throw new IOException("End of stream reached, no data read");
            return null;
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
        ECSMessage msg = new ECSMessage(messageType);

        // Extract fields based on message type
        switch (messageType) {
            case INIT:
//            case UPDATE_METADATA:
                msg.setHashValue(parts.length > 1 ? parts[1] : null); // rangeTo
                msg.setPrevNodeHashValue(parts.length > 2 ? parts[2] : null); // rangeFrom
                msg.setVnodeNum(parts.length > 3 ? parts[3] : null);
                break;
            case TRANSFER:
                msg.setRangeFrom(parts.length > 1 ? parts[1] : null);
                msg.setRangeTo(parts.length > 2 ? parts[2] : null);
                msg.setDestinationServer(parts.length > 3 ? parts[3] : null);
                break;
            case SUCCESS:
            case KEYRANGE_UPDATE:
            case KEYRANGE_READ_UPDATE:
                msg.setDetails(parts.length > 1 ? parts[1] : null);
                break;
            case FAILURE:
                msg.setErrorMessage(parts.length > 1 ? parts[1] : null);
                break;
            case CONNECT:
                msg.setHostName(parts.length > 1 ? parts[1] : null);
                msg.setHostPort(parts.length > 2 ? parts[2] : null);
                msg.setVnodeNum(parts.length > 3 ? parts[3] : null);
                break;
        }
        return msg;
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
//            case UPDATE_METADATA:
                if (hashValue != null && prevNodeHashValue != null && VnodeNum != null) {
                    sb.append(" ").append(hashValue).append(" ").append(prevNodeHashValue).append(" ").append(VnodeNum);
                }
                break;
            case TRANSFER:
                if (rangeFrom != null && rangeTo != null && destinationServer != null) {
                    sb.append(" ").append(rangeFrom).append(" ").append(rangeTo)
                            .append(" ").append(destinationServer);
                }
                break;
            case SUCCESS:
            case KEYRANGE_READ_UPDATE:
            case KEYRANGE_UPDATE:
                if (details != null) {
                    sb.append(" ").append(details);
                }
                break;
            case FAILURE:
                if (errorMessage != null) {
                    sb.append(" ").append(errorMessage);
                }
                break;
            case CONNECT:
                if (hostName != null && hostPort != null && VnodeNum != null) {
                    sb.append(" ").append(hostName).append(" ").append(hostPort).append(" ").append(VnodeNum);
                }
                break;
            default:
                break;
        }

        return sb.toString();
    }
}
