package com.cobalt.ingest.web;

import com.cobalt.ingest.model.GoldenMember;
import com.cobalt.ingest.service.IngestService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;

import java.io.BufferedReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.*;

@RestController
@RequestMapping("/v1/outreach")
public class Todays20Controller {

    private static final String DEFAULT_TENANT = "cobalt-springs";
    private static final Path WINDOWS_PATH =
            Path.of("data/gap_closure_windows.csv");

    private final IngestService ingestService;

    @Value("${cobalt.today:2026-12-16}")
    private String configuredToday;

    @Value("${cobalt.todays20.enabled:true}")
    private boolean enabled;

    public Todays20Controller(IngestService ingestService) {
        this.ingestService = ingestService;
    }

    private record GapWindow(
            String measure,
            LocalDate lastActionableDate,
            String reason
    ) {}

    private record ScoredMember(
            GoldenMember member,
            boolean boost,
            int score,
            List<String> reasons
    ) {}

    @GetMapping("/todays-20")
    public Map<String, Object> todays20(
            @RequestHeader(value = "X-Tenant-Id", required = false)
            String tenantHeader,

            @RequestParam(value = "today", required = false)
            String todayParam,

            @RequestParam(value = "care_manager", required = false)
            String careManagerParam,

            @RequestParam(value = "deadline_weighting", required = false)
            Boolean deadlineWeightingParam
    ) {

        boolean weightingEnabled =
                enabled && (deadlineWeightingParam == null
                        || deadlineWeightingParam);

        String tenantId =
                (tenantHeader == null || tenantHeader.isBlank())
                        ? DEFAULT_TENANT
                        : tenantHeader.trim();

        LocalDate today = LocalDate.parse(
                (todayParam == null || todayParam.isBlank())
                        ? configuredToday
                        : todayParam.trim()
        );

        Map<String, List<GapWindow>> windowsByMember =
                loadWindows(WINDOWS_PATH);

        List<GoldenMember> candidates = new ArrayList<>();
        Set<String> careManagers = new TreeSet<>();

        for (GoldenMember m :
                ingestService.searchMembers(tenantId, null, "active")) {

            if (m.outreachOptOut() || m.openGaps().isEmpty()) {
                continue;
            }

            String cm =
                    (m.careManager() == null || m.careManager().isBlank())
                            ? "unassigned"
                            : m.careManager().trim();

            careManagers.add(cm);

            if (careManagerParam == null
                    || careManagerParam.isBlank()
                    || cm.equalsIgnoreCase(careManagerParam.trim())) {

                candidates.add(m);
            }
        }

        Map<String, List<Map<String, Object>>> byCm =
                new LinkedHashMap<>();

        for (String cm : careManagers) {

            if (careManagerParam != null
                    && !careManagerParam.isBlank()
                    && !cm.equalsIgnoreCase(careManagerParam.trim())) {
                continue;
            }

            List<ScoredMember> scored = new ArrayList<>();

            for (GoldenMember m : candidates) {

                String mCm =
                        (m.careManager() == null
                                || m.careManager().isBlank())
                                ? "unassigned"
                                : m.careManager().trim();

                if (!mCm.equalsIgnoreCase(cm)) {
                    continue;
                }

                boolean boost = false;
                boolean expired = false;

                List<String> reasons = new ArrayList<>();

                for (GapWindow gw :
                        windowsByMember.getOrDefault(
                                m.memberKey(),
                                List.of()
                        )) {

                    long daysLeft = ChronoUnit.DAYS.between(
                            today,
                            gw.lastActionableDate()
                    );

                    if (weightingEnabled
                            && daysLeft >= 0
                            && daysLeft < 30) {

                        boost = true;

                        reasons.add(
                                "closing_lt_30d:"
                                        + gw.measure()
                                        + ":"
                                        + daysLeft
                                        + "d:"
                                        + gw.reason()
                        );

                    } else if (daysLeft < 0) {

                        expired = true;

                        reasons.add(
                                "window_expired:"
                                        + gw.measure()
                                        + ":"
                                        + gw.reason()
                        );
                    }
                }

                if (reasons.isEmpty()) {
                    reasons.add(
                            expired
                                    ? "window_expired_no_boost"
                                    : "standard_measure_year"
                    );
                }

                int score =
                        m.riskTier() * 100
                                + (boost ? 10000 : 0)
                                + m.openGaps().size() * 10;

                scored.add(
                        new ScoredMember(
                                m,
                                boost,
                                score,
                                reasons
                        )
                );
            }

            scored.sort((a, b) -> {

                int cmp = Integer.compare(
                        b.score(),
                        a.score()
                );

                if (cmp != 0) {
                    return cmp;
                }

                return IngestService.outreachComparator()
                        .compare(a.member(), b.member());
            });

            List<Map<String, Object>> top20 =
                    scored.stream()
                            .limit(20)
                            .map(s -> {

                                Map<String, Object> item =
                                        new LinkedHashMap<>();

                                item.put(
                                        "member_key",
                                        s.member().memberKey()
                                );

                                item.put(
                                        "care_manager",
                                        s.member().careManager()
                                );

                                item.put(
                                        "risk_tier",
                                        s.member().riskTier()
                                );

                                item.put(
                                        "open_gaps",
                                        s.member().openGaps()
                                );

                                item.put(
                                        "deadline_boost",
                                        s.boost()
                                );

                                item.put(
                                        "score",
                                        s.score()
                                );

                                item.put(
                                        "reasons",
                                        s.reasons()
                                );

                                return item;
                            })
                            .toList();

            byCm.put(cm, top20);
        }

        return Map.of(
                "tenant_id", tenantId,
                "today", today.toString(),
                "deadline_weighting_enabled", weightingEnabled,
                "limit_per_care_manager", 20,
                "care_managers", byCm
        );
    }

    private Map<String, List<GapWindow>> loadWindows(Path path) {

        Map<String, List<GapWindow>> map = new HashMap<>();

        if (!Files.exists(path)) {
            return map;
        }

        try (BufferedReader br = Files.newBufferedReader(path)) {

            br.readLine(); // Skip CSV header

            String line;

            while ((line = br.readLine()) != null) {

                if (line.isBlank()) {
                    continue;
                }

                String[] p = line.split(",", 4);

                if (p.length < 4) {
                    continue;
                }

                map.computeIfAbsent(
                        p[0].trim(),
                        k -> new ArrayList<>()
                ).add(
                        new GapWindow(
                                p[1].trim(),
                                LocalDate.parse(p[2].trim()),
                                p[3].trim()
                        )
                );
            }

        } catch (Exception e) {

            throw new RuntimeException(
                    "Failed to load gap closure windows from: " + path,
                    e
            );
        }

        return map;
    }
}
