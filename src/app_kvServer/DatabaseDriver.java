package app_kvServer;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.*;

public class DatabaseDriver implements IDatabaseDriver {
    private Path filePath;
    private Connection conn;

    public DatabaseDriver(String filePath) {
        this.filePath = Paths.get(filePath);
    }

    public boolean connect() {
        try {
            Class.forName("org.sqlite.JDBC");
            System.out.println("SQLite JDBC driver loaded successfully.");
        } catch (ClassNotFoundException e) {
            System.out.println("SQLite JDBC driver not found:" + e.getMessage());
            return false;
        }

        String url = "jdbc:sqlite:" + filePath.toString();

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
    public void storeKeyValue(String key, String value) throws SQLException {
        String sql_stmt = "INSERT INTO keyValue(key,value) VALUES(?,?)";

        PreparedStatement pstmt = conn.prepareStatement(sql_stmt);
        pstmt.setString(1, key);
        pstmt.setString(2, value);
        pstmt.execute();
    }

    public void deleteKeyValue(String key) throws SQLException {
        String sql_stmt = "DELETE FROM keyValue WHERE key = ?";

        PreparedStatement pstmt = conn.prepareStatement(sql_stmt);
        pstmt.setString(1, key);
        pstmt.execute();
    }

    public void updateKeyValue(String key, String value) throws SQLException {
        String sql_stmt = "UPDATE keyValue SET value = ? WHERE key = ?";

        PreparedStatement pstmt = conn.prepareStatement(sql_stmt);
        pstmt.setString(1, value);
        pstmt.setString(2, key);
        pstmt.execute();
    }

    public void clearKeyValue() throws SQLException{
        String sql_stmt = "DELETE FROM keyValue";

        PreparedStatement pstmt = conn.prepareStatement(sql_stmt);
        pstmt.execute();
    }
}
