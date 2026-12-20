package com.cobalt.ingest.web;

import com.cobalt.ingest.model.GoldenMember;
import com.cobalt.ingest.service.IngestService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
public class ApiController {
    private static final Logger log = LoggerFactory.getLogger(ApiController.class);

    private final IngestService service;
    private final String defaultTenant;

    public ApiController(IngestService service, @Value("${app.default-tenant}") String defaultTenant) {
        this.service = service;
        this.defaultTenant = defaultTenant;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("status", "ok");
    }

    @GetMapping("/ready")
    public ResponseEntity<Map<String, String>> ready() {
        return service.isReady()
                ? ResponseEntity.ok(Map.of("status", "ready"))
                : ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of("status", "not_ready"));
    }

    @PostMapping("/v1/ingest/members")
    public IngestService.IngestSummary ingestMembers(
            @RequestBody Map<String, Object> payload,
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId,
            @RequestParam(value = "source_name", defaultValue = "api_upload") String sourceName) {
        String tenant = resolveTenant(tenantId);
        var res = service.ingestMembers(tenant, sourceName, payload);
        log.info("ingest_members tenant={} received={} accepted={} rejected={}", tenant, res.received(), res.accepted(), res.rejected());
        return res;
    }

    @PostMapping("/v1/ingest/claims")
    public IngestService.IngestSummary ingestClaims(
            @RequestBody Map<String, Object> payload,
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId,
            @RequestParam(value = "source_name", defaultValue = "claims_upload") String sourceName) {
        String tenant = resolveTenant(tenantId);
        var res = service.ingestClaims(tenant, sourceName, payload);
        log.info("ingest_claims tenant={} received={} accepted={} rejected={}", tenant, res.received(), res.accepted(), res.rejected());
        return res;
    }

    @GetMapping("/v1/members/{memberKey}")
    public ResponseEntity<GoldenMember> getMember(
            @PathVariable String memberKey,
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId) {
        return service.getMember(resolveTenant(tenantId), memberKey)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/v1/members")
    public Map<String, Object> searchMembers(
            @RequestParam(value = "care_manager", required = false) String careManager,
            @RequestParam(value = "enrollment_status", required = false) String enrollmentStatus,
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId) {
        List<GoldenMember> results = service.searchMembers(resolveTenant(tenantId), careManager, enrollmentStatus);
        return Map.of("count", results.size(), "data", results);
    }

    @GetMapping("/v1/outreach/{careManager}")
    public Map<String, Object> outreachList(
            @PathVariable String careManager,
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId) {
        String tenant = resolveTenant(tenantId);
        List<GoldenMember> list = service.getOutreachList(tenant, careManager);
        return Map.of("tenant_id", tenant, "care_manager", careManager, "count", list.size(), "outreach", list);
    }

    @GetMapping("/admin/status")
    public Map<String, Object> adminStatus(
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId) {
        return service.getAdminStatus(resolveTenant(tenantId));
    }

    private String resolveTenant(String header) {
        return (header == null || header.isBlank()) ? defaultTenant : header.trim();
    }
}
