package app_kvServer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.*;

public class DatabaseDriver implements IDatabaseDriver {
    private Path filePath;
    private Connection conn;

    public DatabaseDriver(Path filePath) {
        this.filePath = filePath;
    }

    public boolean connect() throws IOException {
        try {
            Class.forName("org.sqlite.JDBC");
            System.out.println("SQLite JDBC driver loaded successfully.");
        } catch (ClassNotFoundException e) {
            System.out.println("SQLite JDBC driver not found:" + e.getMessage());
            return false;
        }
        if(!Files.exists(filePath)) {
            Files.createDirectories(filePath);
        }
        String dbfile = filePath.toString() + "/KV.db";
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
        } catch (SQLException e) {
            System.out.println(e.getMessage());
            return false;
        }

        return true;
    }

    private void createTableIfNotExists() throws SQLException {
        String sql_stmt = "CREATE TABLE IF NOT EXISTS keyValue (" +
                "	key text PRIMARY KEY," +
                "	value text NOT NULL" +
                ");";

        Statement stmt = conn.createStatement();
        stmt.execute(sql_stmt);
    }

    public void disconnect() {
        try {
            if (conn != null) {
                conn.close();
                System.out.println("Connection to SQLite has been closed.");
            }
        } catch (SQLException e) {
            System.out.println(e.getMessage());
        }
    }

    @Override
    public String findKey(String key) throws SQLException {
        String sql_stmt = "SELECT value FROM keyValue WHERE key = ?";

        PreparedStatement pstmt = conn.prepareStatement(sql_stmt);
        pstmt.setString(1, key);
        ResultSet rs = pstmt.executeQuery();
        if (rs != null) {
            return rs.getString("value");
        }

        return null;
    }

    @Override
    public Boolean storeKeyValue(String key, String value) throws SQLException {
        String sql_stmt = "INSERT INTO keyValue(key,value) VALUES(?,?)";

        PreparedStatement pstmt = conn.prepareStatement(sql_stmt);
        pstmt.setString(1, key);
        pstmt.setString(2, value);
        return (pstmt.executeUpdate()>0); // affected row > 0, operation success
    }

    public Boolean deleteKeyValue(String key) throws SQLException {
        String sql_stmt = "DELETE FROM keyValue WHERE key = ?";

        PreparedStatement pstmt = conn.prepareStatement(sql_stmt);
        pstmt.setString(1, key);
        return (pstmt.executeUpdate()>0); // affected row > 0, operation success
    }

    public Boolean updateKeyValue(String key, String value) throws SQLException {
        String sql_stmt = "UPDATE keyValue SET value = ? WHERE key = ?";

        PreparedStatement pstmt = conn.prepareStatement(sql_stmt);
        pstmt.setString(1, value);
        pstmt.setString(2, key);
        return (pstmt.executeUpdate()>0); // affected row > 0, operation success
    }

    public void clearKeyValue() throws SQLException{
        String sql_stmt = "DELETE FROM keyValue";

        PreparedStatement pstmt = conn.prepareStatement(sql_stmt);
        pstmt.execute();
    }
}
