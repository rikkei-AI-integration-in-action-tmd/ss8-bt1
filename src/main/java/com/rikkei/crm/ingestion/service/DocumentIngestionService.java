package com.rikkei.crm.ingestion.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.document.Document;
import org.springframework.ai.reader.markdown.MarkdownDocumentReader;
import org.springframework.ai.reader.markdown.config.MarkdownDocumentReaderConfig;
import org.springframework.ai.transformer.splitter.TokenTextSplitter;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;

@Service
public class DocumentIngestionService {

    private static final Logger log = LoggerFactory.getLogger(DocumentIngestionService.class);

    private static final int CHUNK_SIZE = 600;
    private static final int MIN_CHUNK_SIZE_CHARS = 120;
    private static final int MIN_CHUNK_LENGTH_TO_EMBED = 5;
    private static final int MAX_NUM_CHUNKS = 10000;
    private static final boolean KEEP_SEPARATOR = true;

    private final VectorStore vectorStore;

    public DocumentIngestionService(VectorStore vectorStore) {
        this.vectorStore = vectorStore;
    }

    @Transactional
    public void ingestDocument(Resource resource, String category) {
        if (resource == null || !resource.exists()) {
            log.error("Khong tim thay tap tin tai lieu hoac Resource khong ton tai: {}", resource != null ? resource.getFilename() : "null");
            throw new IllegalArgumentException("Tai lieu Resource khong ton tai hoac duong dan khong hop le");
        }

        try {
            String fileName = resource.getFilename() != null ? resource.getFilename() : "unknown_document.md";
            log.info("Bat dau tien trinh ETL nap tai lieu CRM: {} (Category: {})", fileName, category);

            MarkdownDocumentReaderConfig config = MarkdownDocumentReaderConfig.builder()
                    .withHorizontalRuleCreateDocument(true)
                    .withIncludeCodeBlock(true)
                    .withIncludeBlockquote(true)
                    .withAdditionalMetadata(Map.of(
                            "category", category,
                            "source_file", fileName
                    ))
                    .build();

            MarkdownDocumentReader reader = new MarkdownDocumentReader(resource, config);
            List<Document> rawDocuments = reader.read();

            if (rawDocuments.isEmpty()) {
                log.warn("Tap tin {} rong hoac dinh dang Markdown khong hop le, khong doc duoc document nao", fileName);
                return;
            }
            log.info("Doc thanh cong {} Markdown section goc tu tap tin {}", rawDocuments.size(), fileName);

            TokenTextSplitter splitter = new TokenTextSplitter(
                    CHUNK_SIZE,
                    MIN_CHUNK_SIZE_CHARS,
                    MIN_CHUNK_LENGTH_TO_EMBED,
                    MAX_NUM_CHUNKS,
                    KEEP_SEPARATOR
            );

            List<Document> splitDocuments = splitter.apply(rawDocuments);
            log.info("Phan tach tai lieu thanh {} vector chunks toi uu (chunkSize={}, minChunkSizeChars={})",
                    splitDocuments.size(), CHUNK_SIZE, MIN_CHUNK_SIZE_CHARS);

            for (Document doc : splitDocuments) {
                doc.getMetadata().put("category", category);
                doc.getMetadata().put("source_file", fileName);
            }

            vectorStore.accept(splitDocuments);
            log.info("Nap thanh cong {} vector chunks vao Supabase pgvector table: vector_store", splitDocuments.size());

        } catch (Exception e) {
            log.error("Loi xay ra trong qua trinh doc, phan tach hoac nap vector store cho tai lieu {}: {}",
                    resource.getFilename(), e.getMessage(), e);
            throw new RuntimeException("Loi ETL pipeline khi nap tai lieu CRM: " + e.getMessage(), e);
        }
    }
}
