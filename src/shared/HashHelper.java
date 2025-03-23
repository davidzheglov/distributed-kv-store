package shared;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

public class HashHelper {
    private static MessageDigest md5 = null; // create md5 digest instance
    static {
        try {
            md5 = MessageDigest.getInstance("MD5");
        } catch (NoSuchAlgorithmException e) {
            e.printStackTrace();
        }
    }
    public static String toMD5Hash(String input) {
        byte[] byteArr = md5.digest(input.getBytes()); // generate 128 bits (16 bytes) hash value
        StringBuilder hs= new StringBuilder();
        String stmp="";
        for (byte value : byteArr) {
            // convert each byte to a character
            int hexValue = value & 0XFF;
            stmp = (Integer.toHexString(hexValue)); /* Note that directly using value byte as input will do
                                                                type conversion on it first to int (32 bits),
                                                                which is not what we expected (a byte should be 8 bits)
                                                                and possibly give us 8 digit hexString.
                                                                Therefore we do bitwise AND operation with 0xFF,
                                                                each hexadecimal digit = 4 bits,
                                                                hence it is retrieving the last 8 bits of the converted
                                                                32 bits. (00...0 at the front will be ignored,
                                                                thus return 2 digits hexString) */
            if(stmp.length() == 1) {
                hs.append("0"); // avoid only 1 digit is returned
            }
            hs.append(stmp);
        }
        return hs.toString();
    }
}
