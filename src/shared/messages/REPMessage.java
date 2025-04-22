//package shared.messages;
//
//import java.io.InputStream;
//
//public class REPMessage implements IREPMessage {
//    Status_REP_Type messageType;
//    String key;
//    String value;
//
//    public static REPMessage toREPMessage(InputStream is) throws Exception {
//        byte[] bytes = new byte[1024];
//        int len = is.read(bytes);
//        if(len == -1) {
//            return null;
//        }
//        String tmp = new String(bytes, 0, len);
//        String[] msgs = tmp.split("\\s+");
//        REPMessage msg = new REPMessage();
//        Status_REP_Type messageType;
//        try {
//            messageType = IREPMessage.Status_REP_Type.valueOf(msgs[0].toUpperCase());
//        } catch (IllegalArgumentException e) {
//            messageType = IREPMessage.Status_REP_Type.FAILED;
//        }
//        msg.setMessageType(messageType);
//        String key = (msgs.length >= 2)? msgs[1] : "null";
//        msg.setKey(key);
//        StringBuilder value = new StringBuilder((msgs.length >= 3) ? msgs[2] : "null");
//        for (int i = 3; i < msgs.length; i++) {
//            value.append(" ");
//            value.append(msgs[i]);
//        }
//        msg.setValue(value.toString());
//        return msg;
//    }
//
//    public void setKey(String key) {
//        this.key = key;
//    }
//
//    public void setMessageType(Status_REP_Type messageType) {
//        this.messageType = messageType;
//    }
//
//    public void setValue(String value) {
//        this.value = value;
//    }
//
//    public Status_REP_Type getMessageType() {
//        return messageType;
//    }
//
//    public String getKey() {
//        return key;
//    }
//
//    public String getValue() {
//        return value;
//    }
//}
