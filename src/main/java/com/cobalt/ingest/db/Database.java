package com.cobalt.ingest.db;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

@Component
public class Database {
    private final String jdbcUrl;

    public Database(@Value("${app.db-path}") String dbPath) {
        File parent = new File(dbPath).getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }
        this.jdbcUrl = "jdbc:sqlite:" + dbPath;
        initSchema();
    }

    public Connection getConnection() throws SQLException {
        Connection conn = DriverManager.getConnection(jdbcUrl);
        try (Statement st = conn.createStatement()) {
            st.execute("PRAGMA journal_mode=WAL;");
            st.execute("PRAGMA busy_timeout=5000;");
        }
        return conn;
    }

    private void initSchema() {
        String sql = """
            CREATE TABLE IF NOT EXISTS ingest_runs (
                run_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                source_name TEXT NOT NULL,
                received_count INTEGER NOT NULL,
                accepted_count INTEGER NOT NULL,
                rejected_count INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS golden_members (
                tenant_id TEXT NOT NULL,
                member_key TEXT NOT NULL,
                first_name TEXT,
                last_name TEXT,
                sex TEXT,
                birth_year INTEGER,
                preferred_language TEXT,
                phone TEXT,
                care_manager TEXT,
                risk_tier INTEGER NOT NULL,
                open_gaps_json TEXT NOT NULL,
                last_contact_at TEXT,
                last_contact_outcome TEXT,
                outreach_opt_out INTEGER NOT NULL,
                enrollment_status TEXT NOT NULL,
                snapshot_event_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (tenant_id, member_key)
            );

            CREATE TABLE IF NOT EXISTS claims (
                tenant_id TEXT NOT NULL,
                member_key TEXT NOT NULL,
                code TEXT NOT NULL,
                service_date TEXT NOT NULL,
                received_date TEXT NOT NULL,
                note TEXT NOT NULL,
                PRIMARY KEY (tenant_id, member_key, code, service_date)
            );

            CREATE TABLE IF NOT EXISTS rejects (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tenant_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                source_name TEXT NOT NULL,
                reason TEXT NOT NULL,
                payload_hash TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """;
        try (Connection conn = getConnection(); Statement st = conn.createStatement()) {
            st.executeUpdate(sql);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to initialize SQLite schema", e);
        }
    }
}