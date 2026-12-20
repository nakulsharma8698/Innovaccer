package com.cobalt.ingest;

import com.cobalt.ingest.db.Database;
import com.cobalt.ingest.model.GoldenMember;
import com.cobalt.ingest.service.IngestService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class IngestServiceTest {
    private IngestService service;

    @BeforeEach
    void setUp(@TempDir Path tempDir) {
        Database db = new Database(tempDir.resolve("test.db").toString());
        service = new IngestService(db);
    }

    @Test
    void replayIsIdempotentAndDoesNotDoubleCount() {
        Map<String, Object> payload = Map.of(
                "snapshot_date", "2026-12-10",
                "data", List.of(Map.of(
                        "member_key", "SYN-M-1",
                        "risk_tier", 3,
                        "open_gaps", List.of("EED"),
                        "outreach_opt_out", "0",
                        "enrollment_status", "active",
                        "care_manager", "Brooks T."
                ))
        );

        service.ingestMembers("t1", "p1", payload);
        service.ingestMembers("t1", "p1_replay", payload);

        @SuppressWarnings("unchecked")
        Map<String, Integer> counts = (Map<String, Integer>) service.getAdminStatus("t1").get("counts");
        assertEquals(1, counts.get("golden_members"));
    }

    @Test
    void eventTimeMergeIgnoresOlderSnapshotAndAppliesNewerClaim() {
        Map<String, Object> newer = Map.of(
                "snapshot_date", "2026-12-10",
                "data", List.of(Map.of(
                        "member_key", "SYN-M-2",
                        "risk_tier", 2,
                        "open_gaps", List.of("EED", "BCS-E"),
                        "outreach_opt_out", "N",
                        "enrollment_status", "active",
                        "care_manager", "Ito M."
                ))
        );
        Map<String, Object> older = Map.of(
                "snapshot_date", "2026-12-01",
                "data", List.of(Map.of(
                        "member_key", "SYN-M-2",
                        "risk_tier", 1,
                        "open_gaps", List.of("EED"),
                        "outreach_opt_out", "Y",
                        "enrollment_status", "active",
                        "care_manager", "Ito M."
                ))
        );
        service.ingestMembers("t1", "newer", newer);
        service.ingestMembers("t1", "older", older);

        GoldenMember m = service.getMember("t1", "SYN-M-2").orElseThrow();
        assertEquals(2, m.riskTier());
        assertFalse(m.outreachOptOut());

        // Claim closes EED after snapshot
        service.ingestClaims("t1", "claims", Map.of(
                "data", List.of(Map.of(
                        "member_key", "SYN-M-2",
                        "code", "EED",
                        "service_date", "2026-12-13",
                        "received_date", "2026-12-15",
                        "note", "closes_gap"
                ))
        ));
        assertEquals(List.of("BCS-E"), service.getMember("t1", "SYN-M-2").orElseThrow().openGaps());
    }

    @Test
    void outreachExcludesOptedOutDeceasedAndRanksByRiskAndGaps() {
        service.ingestMembers("t1", "p1", Map.of(
                "snapshot_date", "2026-12-10",
                "data", List.of(
                        Map.of("member_key", "M-OPT-OUT", "risk_tier", 4, "open_gaps", List.of("EED"),
                                "outreach_opt_out", "TRUE", "enrollment_status", "active", "care_manager", "Gomez L."),
                        Map.of("member_key", "M-DEAD", "risk_tier", 4, "open_gaps", List.of("EED"),
                                "outreach_opt_out", "N", "enrollment_status", "deceased", "care_manager", "Gomez L."),
                        Map.of("member_key", "M-LOW", "risk_tier", 1, "open_gaps", List.of("EED"),
                                "outreach_opt_out", "no", "enrollment_status", "active", "care_manager", "Gomez L."),
                        Map.of("member_key", "M-HIGH", "risk_tier", 3, "open_gaps", List.of("EED", "BCS-E"),
                                "outreach_opt_out", "", "enrollment_status", "active", "care_manager", "Gomez L.")
                )
        ));

        List<GoldenMember> outreach = service.getOutreachList("t1", "Gomez L.");
        assertEquals(List.of("M-HIGH", "M-LOW"), outreach.stream().map(GoldenMember::memberKey).toList());
    }
}