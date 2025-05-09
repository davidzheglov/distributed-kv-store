package app_kvServer;

import shared.HashHelper;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.util.ArrayList;
import java.util.List;

public class DatabaseDriver implements IDatabaseDriver {
    private Path filePath;
    private Connection conn;
    public static final String HEX_ALL_F = "FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF"; // 16 bytes (32 hex chars)
    public static final String HEX_ALL_0 = "00000000000000000000000000000000"; // 16 bytes (32 hex chars)
    private String serverName = "default";

    public String getServerName() {
        return serverName;
    }

    public DatabaseDriver(Path filePath, String serverName) {
        this.filePath = filePath;
        this.serverName = serverName;
    }

    public boolean connect() throws IOException {
        try {
            Class.forName("org.sqlite.JDBC");
//            System.out.println("SQLite JDBC driver loaded successfully.");
        } catch (ClassNotFoundException e) {
            System.out.println("SQLite JDBC driver not found:" + e.getMessage());
            return false;
        }
        if(!Files.exists(filePath)) {
            Files.createDirectories(filePath);
        }
        String dbfile = filePath.toString() + "/KV-" + getServerName() +".db";
        String url = "jdbc:sqlite:" + dbfile;

        try {
            conn = DriverManager.getConnection(url);
            System.out.println("Connection to SQLite has been established.");
        } catch (SQLException e) {
            System.out.println(e.getMessage());
            return false;
        }

        try {
            createTableIfNotExists();
            createIndexOnTable();
        } catch (SQLException e) {
            System.out.println(e.getMessage());
            return false;
        }
        return true;
    }

    private void createTableIfNotExists() throws SQLException {
        String sql_stmt = "CREATE TABLE IF NOT EXISTS keyValue (" +
                "   hex_hash TEXT NOT NULL,"+
                "	key text PRIMARY KEY," +
                "	value text NOT NULL" +
                ");";

        Statement stmt = conn.createStatement();
        stmt.execute(sql_stmt);
    }

    private void createIndexOnTable() throws SQLException {
        String sql_stmt = "CREATE INDEX IF NOT EXISTS idx ON keyValue(hex_hash);";
        Statement stmt = conn.createStatement();
        stmt.execute(sql_stmt);
    }

    public void disconnect() {
        try {
            if (conn != null) {
                conn.close();
//                System.out.println("Connection to SQLite has been closed.");
            }
        } catch (SQLException e) {
            System.out.println(e.getMessage());
        }
    }

    @Override
    public String findKey(String key) {
        String sql_stmt = "SELECT value FROM keyValue WHERE key = ?";

        PreparedStatement pstmt = null;
        try {
            pstmt = conn.prepareStatement(sql_stmt);
            pstmt.setString(1, key);
            ResultSet rs = pstmt.executeQuery();
            if (rs != null) {
                return rs.getString("value");
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
        return null;
    }

    public List<String> showAll() {
        String sql_stmt = "SELECT * FROM keyValue";
        List<String> results = new ArrayList<>();
        PreparedStatement pstmt = null;
        try {
            pstmt = conn.prepareStatement(sql_stmt);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
        try (ResultSet rs = pstmt.executeQuery()) {
            while (rs.next()) {
                StringBuilder sb = new StringBuilder();
                sb.append(rs.getString("hex_hash"))
                        .append(",")
                        .append(rs.getString("key"))
                        .append(",")
                        .append(rs.getString("value"))
                        .append(";");
                results.add(sb.toString());
            }
        }
        catch (SQLException e) {
            throw new RuntimeException(e);
        }
        return results;
    }

    public List<String> findKeyWithHash(String rangeFrom, String rangeTo) {
        //if (rangeFrom > rangeTo)
        String sql;
        if (new BigInteger(rangeFrom, 16).compareTo(new BigInteger(rangeTo, 16)) > 0) {
            // Wrap-around case (rangeFrom > rangeTo)
            sql = "SELECT hex_hash, key, value FROM keyValue " +
                    "WHERE (hex_hash >= ? AND hex_hash <= ?) OR " +
                    "(hex_hash >= ? OR hex_hash <= ?) " +
                    "ORDER BY hex_hash";
        } else {
            // Normal case (rangeFrom <= rangeTo)
            sql = "SELECT hex_hash, key, value FROM keyValue " +
                    "WHERE hex_hash >= ? AND hex_hash <= ? " +
                    "ORDER BY hex_hash";
        }

        List<String> results = new ArrayList<>();

        try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
            if (new BigInteger(rangeFrom, 16).compareTo(new BigInteger(rangeTo, 16)) > 0) {
                // Wrap-around: [rangeFrom → FFFFFFF...] OR [00000... → rangeTo]
                pstmt.setString(1, rangeFrom);
                pstmt.setString(2, HEX_ALL_F);
                pstmt.setString(3, HEX_ALL_0);
                pstmt.setString(4, rangeTo);
            } else {
                // Normal range: [rangeFrom → rangeTo]
                pstmt.setString(1, rangeFrom);
                pstmt.setString(2, rangeTo);
            }

            try (ResultSet rs = pstmt.executeQuery()) {
                while (rs.next()) {
                    StringBuilder sb = new StringBuilder();
                    sb.append(rs.getString("hex_hash"))
                            .append(",")
                            .append(rs.getString("key"))
                            .append(",")
                            .append(rs.getString("value"))
                            .append(";");
                    results.add(sb.toString());
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
        return results;
    }

    @Override
    public Boolean storeKeyValue(String key, String value) {
        String sql_stmt = "INSERT INTO keyValue(hex_hash,key,value) VALUES(?,?,?)";

        PreparedStatement pstmt = null;
        try {
            pstmt = conn.prepareStatement(sql_stmt);
            pstmt.setString(1, HashHelper.toMD5Hash(key));
            pstmt.setString(2, key);
            pstmt.setString(3, value);
            return (pstmt.executeUpdate()>0); // affected row > 0, operation success
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    public Boolean deleteKeyValue(String key) {
        String sql_stmt = "DELETE FROM keyValue WHERE key = ?";

        PreparedStatement pstmt = null;
        try {
            pstmt = conn.prepareStatement(sql_stmt);
            pstmt.setString(1, key);
            return (pstmt.executeUpdate()>0); // affected row > 0, operation success
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    public Boolean updateKeyValue(String key, String value) {
        String sql_stmt = "UPDATE keyValue SET value = ? WHERE key = ?";

        PreparedStatement pstmt = null;
        try {
            pstmt = conn.prepareStatement(sql_stmt);
            pstmt.setString(1, value);
            pstmt.setString(2, key);
            return (pstmt.executeUpdate()>0); // affected row > 0, operation success
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    public void clearKeyValue(){
        String sql_stmt = "DELETE FROM keyValue";

        PreparedStatement pstmt = null;
        try {
            pstmt = conn.prepareStatement(sql_stmt);
            pstmt.execute();
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }
}
