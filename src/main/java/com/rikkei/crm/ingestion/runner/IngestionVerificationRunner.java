package com.rikkei.crm.ingestion.runner;

import com.rikkei.crm.ingestion.service.DocumentIngestionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Component;

@Component
public class IngestionVerificationRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(IngestionVerificationRunner.class);

    private final DocumentIngestionService documentIngestionService;

    public IngestionVerificationRunner(DocumentIngestionService documentIngestionService) {
        this.documentIngestionService = documentIngestionService;
    }

    @Override
    public void run(String... args) {
        log.info("================================================================================");
        log.info("CHAY THU NGHIEM ETL PIPELINE NAP TAI LIEU CRM VAO SUPABASE PGVECTOR");
        log.info("================================================================================");

        try {
            Resource validResource = new ClassPathResource("docs/crm-guideline.md");
            log.info("1. Nap tai lieu hop le: crm-guideline.md");
            documentIngestionService.ingestDocument(validResource, "CSKH_POLICY");
            log.info("[KET QUA]: Nap tai lieu hop le thanh cong vao VectorStore.");

            log.info("2. Kiem thu co che phong thu voi file khong ton tai");
            Resource invalidResource = new ClassPathResource("docs/non-existent-file.md");
            try {
                documentIngestionService.ingestDocument(invalidResource, "INVALID_CATEGORY");
            } catch (IllegalArgumentException e) {
                log.info("[KET QUA BAT NGOAI LE]: Da bat dung ngoai le khi file khong ton tai -> {}", e.getMessage());
            }

        } catch (Exception e) {
            log.error("Loi trong qua trinh kiem thu runner: {}", e.getMessage(), e);
        }
        log.info("================================================================================");
    }
}
