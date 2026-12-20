package com.cobalt.ingest.config;

import com.cobalt.ingest.service.IngestService;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.io.File;
import java.util.List;
import java.util.Map;

@Component
public class DataSeeder implements CommandLineRunner {
    private static final Logger log = LoggerFactory.getLogger(DataSeeder.class);

    private final IngestService ingestService;
    private final String seedDir;
    private final String defaultTenant;
    private final ObjectMapper mapper = new ObjectMapper();

    public DataSeeder(IngestService ingestService,
                      @Value("${app.seed-dir}") String seedDir,
                      @Value("${app.default-tenant}") String defaultTenant) {
        this.ingestService = ingestService;
        this.seedDir = seedDir;
        this.defaultTenant = defaultTenant;
    }

    @Override
    public void run(String... args) throws Exception {
        Map<String, Object> status = ingestService.getAdminStatus(defaultTenant);
        @SuppressWarnings("unchecked")
        Map<String, Integer> counts = (Map<String, Integer>) status.get("counts");
        if (counts.get("golden_members") > 0) return;

        for (String name : List.of("members_page_1.json", "members_page_2.json", "members_page_3.json")) {
            File f = new File(seedDir, name);
            if (f.exists()) {
                Map<String, Object> payload = mapper.readValue(f, new TypeReference<>() {});
                ingestService.ingestMembers(defaultTenant, name, payload);
            }
        }
        File claimsFile = new File(seedDir, "recent_claims.json");
        if (claimsFile.exists()) {
            Map<String, Object> payload = mapper.readValue(claimsFile, new TypeReference<>() {});
            ingestService.ingestClaims(defaultTenant, "recent_claims.json", payload);
        }
        log.info("seed_complete tenant={}", defaultTenant);
    }
}