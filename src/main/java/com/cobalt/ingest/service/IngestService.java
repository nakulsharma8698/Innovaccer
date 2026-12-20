package com.cobalt.ingest.service;

import com.cobalt.ingest.db.Database;
import com.cobalt.ingest.model.GoldenMember;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.*;
import java.time.Instant;
import java.util.*;

@Service
public class IngestService {
    private static final Set<String> OPT_OUT_TRUE = Set.of("y", "yes", "true", "1", "t");
    private static final Set<String> OPT_OUT_FALSE = Set.of("n", "no", "false", "0", "f", "");
    private static final Set<String> VALID_STATUSES = Set.of("active", "pending", "deceased");

    private final Database db;
    private final ObjectMapper mapper = new ObjectMapper();

    public IngestService(Database db) {
        this.db = db;
    }

    public record OptOutResult(boolean optedOut, boolean valid) {}
    public record IngestSummary(String runId, int received, int accepted, int rejected) {}

    public static OptOutResult normalizeOptOut(Object raw) {
        if (raw == null) return new OptOutResult(false, true);
        if (raw instanceof Boolean b) return new OptOutResult(b, true);
        String val = raw.toString().trim().toLowerCase(Locale.ROOT);
        if (OPT_OUT_TRUE.contains(val)) return new OptOutResult(true, true);
        if (OPT_OUT_FALSE.contains(val)) return new OptOutResult(false, true);
        return new OptOutResult(true, false);
    }

    @SuppressWarnings("unchecked")
    public IngestSummary ingestMembers(String tenantId, String sourceName, Map<String, Object> payload) {
        String snapshotDate = asString(payload.get("snapshot_date"));
        if (snapshotDate == null || snapshotDate.isBlank()) {
            throw new IllegalArgumentException("Missing snapshot_date");
        }
        List<Map<String, Object>> rows = (List<Map<String, Object>>) payload.getOrDefault("data", List.of());
        String runId = UUID.randomUUID().toString();
        String now = Instant.now().toString();
        int accepted = 0, rejected = 0;

        try (Connection conn = db.getConnection()) {
            conn.setAutoCommit(false);
            for (Map<String, Object> row : rows) {
                String memberKey = asString(row.get("member_key"));
                String enrollment = asString(row.get("enrollment_status"));
                enrollment = enrollment == null ? "" : enrollment.trim().toLowerCase(Locale.ROOT);
                Integer riskTier = asInt(row.get("risk_tier"));
                OptOutResult optOut = normalizeOptOut(row.get("outreach_opt_out"));

                if (memberKey == null || memberKey.isBlank() || !VALID_STATUSES.contains(enrollment) || riskTier == null) {
                    rejected++;
                    insertReject(conn, tenantId, runId, sourceName, "validation_failed", hashRow(row), now);
                    continue;
                }
                if (!optOut.valid()) {
                    insertReject(conn, tenantId, runId, sourceName, "unknown_opt_out_defaulted_true", hashRow(row), now);
                }

                String existingSnapshot = getExistingSnapshot(conn, tenantId, memberKey);
                if (existingSnapshot != null && existingSnapshot.compareTo(snapshotDate) > 0) {
                    accepted++;
                    continue;
                }

                Set<String> gaps = new TreeSet<>();
                Object rawGaps = row.get("open_gaps");
                if (rawGaps instanceof Collection<?> col) {
                    for (Object g : col) if (g != null) gaps.add(g.toString());
                }

                Set<String> closedByClaims = getClosedGapCodes(conn, tenantId, memberKey, snapshotDate);
                gaps.removeAll(closedByClaims);

                upsertMember(conn, tenantId, memberKey, row, riskTier, mapper.writeValueAsString(new ArrayList<>(gaps)),
                        optOut.optedOut(), enrollment, snapshotDate, now);
                accepted++;
            }

            insertRun(conn, runId, tenantId, sourceName, rows.size(), accepted, rejected, now);
            conn.commit();
        } catch (Exception e) {
            throw new RuntimeException("Failed to ingest members", e);
        }
        return new IngestSummary(runId, rows.size(), accepted, rejected);
    }

    @SuppressWarnings("unchecked")
    public IngestSummary ingestClaims(String tenantId, String sourceName, Map<String, Object> payload) {
        List<Map<String, Object>> rows = (List<Map<String, Object>>) payload.getOrDefault("data", List.of());
        String runId = UUID.randomUUID().toString();
        String now = Instant.now().toString();
        int accepted = 0, rejected = 0;

        try (Connection conn = db.getConnection()) {
            conn.setAutoCommit(false);
            for (Map<String, Object> row : rows) {
                String memberKey = asString(row.get("member_key"));
                String code = asString(row.get("code"));
                String serviceDate = asString(row.get("service_date"));
                String receivedDate = asString(row.get("received_date"));
                String note = Optional.ofNullable(asString(row.get("note"))).orElse("informational");

                if (isBlank(memberKey) || isBlank(code) || isBlank(serviceDate) || isBlank(receivedDate)) {
                    rejected++;
                    insertReject(conn, tenantId, runId, sourceName, "missing_claim_fields", hashRow(row), now);
                    continue;
                }

                try (PreparedStatement ps = conn.prepareStatement("""
                    INSERT INTO claims (tenant_id, member_key, code, service_date, received_date, note)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(tenant_id, member_key, code, service_date) DO UPDATE SET
                        received_date = MAX(claims.received_date, excluded.received_date),
                        note = excluded.note
                    """)) {
                    ps.setString(1, tenantId);
                    ps.setString(2, memberKey);
                    ps.setString(3, code);
                    ps.setString(4, serviceDate);
                    ps.setString(5, receivedDate);
                    ps.setString(6, note);
                    ps.executeUpdate();
                }

                if ("closes_gap".equalsIgnoreCase(note)) {
                    closeGapIfNewer(conn, tenantId, memberKey, code, serviceDate, now);
                }
                accepted++;
            }

            insertRun(conn, runId, tenantId, sourceName, rows.size(), accepted, rejected, now);
            conn.commit();
        } catch (Exception e) {
            throw new RuntimeException("Failed to ingest claims", e);
        }
        return new IngestSummary(runId, rows.size(), accepted, rejected);
    }

    public Optional<GoldenMember> getMember(String tenantId, String memberKey) {
        try (Connection conn = db.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT * FROM golden_members WHERE tenant_id=? AND member_key=?")) {
            ps.setString(1, tenantId);
            ps.setString(2, memberKey);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapMember(rs)) : Optional.empty();
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public List<GoldenMember> searchMembers(String tenantId, String careManager, String enrollmentStatus) {
        StringBuilder sql = new StringBuilder("SELECT * FROM golden_members WHERE tenant_id=?");
        List<String> params = new ArrayList<>(List.of(tenantId));
        if (!isBlank(careManager)) {
            sql.append(" AND care_manager=?");
            params.add(careManager);
        }
        if (!isBlank(enrollmentStatus)) {
            sql.append(" AND enrollment_status=?");
            params.add(enrollmentStatus);
        }
        return queryMembers(sql.toString(), params);
    }

    public List<GoldenMember> getOutreachList(String tenantId, String careManager) {
        String sql = """
            SELECT * FROM golden_members
            WHERE tenant_id=? AND care_manager=?
              AND enrollment_status='active'
              AND outreach_opt_out=0
            """;
        return queryMembers(sql, List.of(tenantId, careManager)).stream()
                .filter(m -> !m.openGaps().isEmpty())
                .sorted(outreachComparator())
                .toList();
    }

    public static Comparator<GoldenMember> outreachComparator() {
        return Comparator
                .comparingInt(GoldenMember::riskTier).reversed()
                .thenComparing(Comparator.comparingInt((GoldenMember m) -> m.openGaps().size()).reversed())
                .thenComparing(m -> m.lastContactAt() == null ? 0 : 1)
                .thenComparing(m -> m.lastContactAt() == null ? "" : m.lastContactAt())
                .thenComparing(GoldenMember::memberKey);
    }

    public Map<String, Object> getAdminStatus(String tenantId) {
        try (Connection conn = db.getConnection()) {
            Map<String, Object> counts = Map.of(
                    "golden_members", count(conn, "SELECT COUNT(*) FROM golden_members WHERE tenant_id=?", tenantId),
                    "claims", count(conn, "SELECT COUNT(*) FROM claims WHERE tenant_id=?", tenantId),
                    "rejects", count(conn, "SELECT COUNT(*) FROM rejects WHERE tenant_id=?", tenantId)
            );
            List<Map<String, Object>> runs = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT run_id, source_name, received_count, accepted_count, rejected_count, created_at " +
                    "FROM ingest_runs WHERE tenant_id=? ORDER BY created_at DESC LIMIT 20")) {
                ps.setString(1, tenantId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        runs.add(Map.of(
                                "run_id", rs.getString("run_id"),
                                "source_name", rs.getString("source_name"),
                                "received", rs.getInt("received_count"),
                                "accepted", rs.getInt("accepted_count"),
                                "rejected", rs.getInt("rejected_count"),
                                "created_at", rs.getString("created_at")
                        ));
                    }
                }
            }
            return Map.of("tenant_id", tenantId, "counts", counts, "recent_ingest_runs", runs);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    public boolean isReady() {
        try (Connection conn = db.getConnection(); Statement st = conn.createStatement()) {
            st.executeQuery("SELECT 1");
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    private List<GoldenMember> queryMembers(String sql, List<String> params) {
        List<GoldenMember> list = new ArrayList<>();
        try (Connection conn = db.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < params.size(); i++) ps.setString(i + 1, params.get(i));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) list.add(mapMember(rs));
            }
            return list;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private GoldenMember mapMember(ResultSet rs) throws Exception {
        List<String> gaps = mapper.readValue(rs.getString("open_gaps_json"), new TypeReference<>() {});
        int by = rs.getInt("birth_year");
        Integer birthYear = rs.wasNull() ? null : by;
        return new GoldenMember(
                rs.getString("tenant_id"),
                rs.getString("member_key"),
                rs.getString("first_name"),
                rs.getString("last_name"),
                rs.getString("sex"),
                birthYear,
                rs.getString("preferred_language"),
                rs.getString("phone"),
                rs.getString("care_manager"),
                rs.getInt("risk_tier"),
                gaps,
                rs.getString("last_contact_at"),
                rs.getString("last_contact_outcome"),
                rs.getInt("outreach_opt_out") == 1,
                rs.getString("enrollment_status"),
                rs.getString("snapshot_event_at")
        );
    }

    private String getExistingSnapshot(Connection conn, String tenantId, String memberKey) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT snapshot_event_at FROM golden_members WHERE tenant_id=? AND member_key=?")) {
            ps.setString(1, tenantId);
            ps.setString(2, memberKey);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private Set<String> getClosedGapCodes(Connection conn, String tenantId, String memberKey, String snapshotDate) throws SQLException {
        Set<String> closed = new HashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT code FROM claims WHERE tenant_id=? AND member_key=? AND note='closes_gap' AND service_date >= ?")) {
            ps.setString(1, tenantId);
            ps.setString(2, memberKey);
            ps.setString(3, snapshotDate);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) closed.add(rs.getString(1));
            }
        }
        return closed;
    }

    private void closeGapIfNewer(Connection conn, String tenantId, String memberKey, String code, String serviceDate, String now) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT open_gaps_json, snapshot_event_at FROM golden_members WHERE tenant_id=? AND member_key=?")) {
            ps.setString(1, tenantId);
            ps.setString(2, memberKey);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return;
                String snapshot = rs.getString("snapshot_event_at");
                if (serviceDate.compareTo(snapshot) < 0) return;
                List<String> gaps = mapper.readValue(rs.getString("open_gaps_json"), new TypeReference<>() {});
                if (gaps.remove(code)) {
                    try (PreparedStatement upd = conn.prepareStatement(
                            "UPDATE golden_members SET open_gaps_json=?, updated_at=? WHERE tenant_id=? AND member_key=?")) {
                        upd.setString(1, mapper.writeValueAsString(gaps));
                        upd.setString(2, now);
                        upd.setString(3, tenantId);
                        upd.setString(4, memberKey);
                        upd.executeUpdate();
                    }
                }
            }
        }
    }

    private void upsertMember(Connection conn, String tenantId, String memberKey, Map<String, Object> row,
                              int riskTier, String gapsJson, boolean optOut, String enrollment,
                              String snapshotDate, String now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            INSERT INTO golden_members (
                tenant_id, member_key, first_name, last_name, sex, birth_year,
                preferred_language, phone, care_manager, risk_tier, open_gaps_json,
                last_contact_at, last_contact_outcome, outreach_opt_out,
                enrollment_status, snapshot_event_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(tenant_id, member_key) DO UPDATE SET
                first_name=excluded.first_name, last_name=excluded.last_name, sex=excluded.sex,
                birth_year=excluded.birth_year, preferred_language=excluded.preferred_language,
                phone=excluded.phone, care_manager=excluded.care_manager, risk_tier=excluded.risk_tier,
                open_gaps_json=excluded.open_gaps_json, last_contact_at=excluded.last_contact_at,
                last_contact_outcome=excluded.last_contact_outcome, outreach_opt_out=excluded.outreach_opt_out,
                enrollment_status=excluded.enrollment_status, snapshot_event_at=excluded.snapshot_event_at,
                updated_at=excluded.updated_at
            """)) {
            ps.setString(1, tenantId);
            ps.setString(2, memberKey);
            ps.setString(3, asString(row.get("first_name")));
            ps.setString(4, asString(row.get("last_name")));
            ps.setString(5, asString(row.get("sex")));
            Integer birthYear = asInt(row.get("birth_year"));
            if (birthYear == null) ps.setNull(6, Types.INTEGER); else ps.setInt(6, birthYear);
            ps.setString(7, asString(row.get("preferred_language")));
            ps.setString(8, asString(row.get("phone")));
            ps.setString(9, asString(row.get("care_manager")));
            ps.setInt(10, riskTier);
            ps.setString(11, gapsJson);
            ps.setString(12, asString(row.get("last_contact_at")));
            ps.setString(13, asString(row.get("last_contact_outcome")));
            ps.setInt(14, optOut ? 1 : 0);
            ps.setString(15, enrollment);
            ps.setString(16, snapshotDate);
            ps.setString(17, now);
            ps.executeUpdate();
        }
    }

    private void insertRun(Connection conn, String runId, String tenantId, String sourceName,
                           int received, int accepted, int rejected, String now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO ingest_runs (run_id, tenant_id, source_name, received_count, accepted_count, rejected_count, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)")) {
            ps.setString(1, runId);
            ps.setString(2, tenantId);
            ps.setString(3, sourceName);
            ps.setInt(4, received);
            ps.setInt(5, accepted);
            ps.setInt(6, rejected);
            ps.setString(7, now);
            ps.executeUpdate();
        }
    }

    private void insertReject(Connection conn, String tenantId, String runId, String sourceName,
                              String reason, String payloadHash, String now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rejects (tenant_id, run_id, source_name, reason, payload_hash, created_at) VALUES (?, ?, ?, ?, ?, ?)")) {
            ps.setString(1, tenantId);
            ps.setString(2, runId);
            ps.setString(3, sourceName);
            ps.setString(4, reason);
            ps.setString(5, payloadHash);
            ps.setString(6, now);
            ps.executeUpdate();
        }
    }

    private int count(Connection conn, String sql, String tenantId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, tenantId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : 0;
            }
        }
    }

    private String hashRow(Map<String, Object> row) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(mapper.writeValueAsString(row).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest).substring(0, 16);
        } catch (Exception e) {
            return "hash_error";
        }
    }

    private static String asString(Object o) { return o == null ? null : o.toString(); }
    private static boolean isBlank(String s) { return s == null || s.isBlank(); }
    private static Integer asInt(Object o) {
        if (o instanceof Number n) return n.intValue();
        try { return o == null ? null : Integer.parseInt(o.toString().trim()); }
        catch (NumberFormatException e) { return null; }
    }
}
