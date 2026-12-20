package com.cobalt.ingest.model;

import java.util.List;

public record GoldenMember(
        String tenantId,
        String memberKey,
        String firstName,
        String lastName,
        String sex,
        Integer birthYear,
        String preferredLanguage,
        String phone,
        String careManager,
        int riskTier,
        List<String> openGaps,
        String lastContactAt,
        String lastContactOutcome,
        boolean outreachOptOut,
        String enrollmentStatus,
        String snapshotEventAt
) {}