BÀI 1: XÂY DỰNG ETL PIPELINE NẠP TÀI LIỆU CRM VÀO SUPABASE PGVECTOR

1. TỔNG QUAN VÀ MỤC TIÊU BÀI TẬP

Bài tập triển khai một ETL (Extract - Transform - Load) Pipeline hoàn chỉnh bằng Java Spring AI để đọc tài liệu chăm sóc khách hàng (CSKH) định dạng Markdown, phân tách văn bản thành các vector chunks tối ưu và nạp vào cơ sở dữ liệu PostgreSQL pgvector trên nền tảng Supabase Cloud.

Hệ thống sử dụng mô hình embedding local nomic-embed-text (768 chiều) chạy qua Ollama, kết hợp connection pool HikariCP được tinh chỉnh phù hợp với giới hạn của Supabase Free Tier.


2. CẤU HÌNH HỆ THỐNG (APPLICATION.YML)

```yaml
spring:
  application:
    name: crm-document-ingestion
  datasource:
    url: jdbc:postgresql://aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres?sslmode=require
    username: postgres.your_project_id
    password: YourSecurePassword
    driver-class-name: org.postgresql.Driver
    hikari:
      maximum-pool-size: 4
      minimum-idle: 2
      idle-timeout: 30000
      connection-timeout: 20000

  ai:
    vectorstore:
      pgvector:
        table-name: vector_store
        dimension: 768
        distance-type: COSINE
        index-type: HNSW
        initialize-schema: true
    ollama:
      base-url: http://localhost:11434
      embedding:
        options:
          model: nomic-embed-text
```


3. MÃ NGUỒN JAVA SERVICE (DOCUMENTINGESTIONSERVICE.JAVA)

```java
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
```


4. GIẢI THÍCH LÝ DO CẤU HÌNH MAXIMUM-POOL-SIZE VÀ PHÂN TÍCH THAM SỐ MINCHUNKSIZECHARS

4.1. Lý do giới hạn maximum-pool-size xuống 4 khi kết nối Supabase Free Tier:
- Giới hạn kết nối đồng thời của Supabase Free Tier:
  Trên gói Supabase Free Tier, cơ sở dữ liệu PostgreSQL được cấp phát tài nguyên điện toán chia sẻ (Shared Compute) với giới hạn kết nối trực tiếp (Direct Connection) rất thấp (thường chỉ từ 15 đến 20 connections tối đa cho toàn bộ project bao gồm cả dashboard, auth server, storage và application backend).
- Cơ chế PgBouncer Connection Pooler (Port 6543):
  Khi kết nối qua Transaction Pooler của Supabase trên cổng 6543, PgBouncer quản lý các kết nối ngắn hạn. Nếu mỗi instance Spring Boot mở mặc định 10-20 kết nối HikariCP, hệ thống sẽ nhanh chóng chạm ngưỡng giới hạn (Max Client Connections Exceeded), dẫn đến hiện tượng "FATAL: remaining connection slots are reserved for non-replication superuser connections" hoặc "Connection refused".
- Tránh Pool Starvation và Connection Spikes:
  Việc giới hạn maximum-pool-size = 4 và minimum-idle = 2 giúp ứng dụng:
  + Đảm bảo luôn có 2-4 kết nối sẵn sàng xử lý batch ETL và truy vấn vector.
  + Không chiếm dụng tài nguyên kết nối của các dịch vụ khác cùng kết nối tới Supabase.
  + Tránh bị PgBouncer ngắt kết nối đột ngột (Drop Connection) do giữ connection nhàn rỗi quá lâu nhờ cấu hình idle-timeout = 30000ms.

4.2. Phân tích tác động của tham số minChunkSizeChars trong TokenTextSplitter đối với chất lượng truy vấn RAG:
- Loại bỏ các mẩu vụn văn bản rác (Noise and Fragment Elimination):
  Khi bộ tách từ (Tokenizer) xử lý các đoạn văn bản Markdown, các phần tử như tiêu đề đơn lẻ ("# Quy định"), dòng ngắt trang, dấu gạch ngang phân cách, hoặc bullet point 1-2 từ có thể bị cắt thành các chunk siêu nhỏ (dưới 50 ký tự).
  Nếu không có minChunkSizeChars = 120, những mẩu vụn này sẽ được vector hóa và đẩy vào vector_store. Các vector vụn này không chứa đủ ngữ cảnh ngữ nghĩa hoàn chỉnh nhưng lại có thể đạt điểm tương đồng giả tạo (False Positive) với một số từ khóa truy vấn ngắn, chiếm mất vị trí trong Top K kết quả trả về.
- Nâng cao độ chính xác Semantic Search và Cosine Similarity:
  Tham số minChunkSizeChars = 120 bắt buộc mỗi chunk sau khi tách phải đạt độ dài tối thiểu 120 ký tự (tương đương 25-35 từ). Điều này đảm bảo mỗi chunk đều chứa ít nhất một mệnh đề hoặc một điều khoản có nghĩa hoàn chỉnh (gồm đối tượng, điều kiện và hành động), giúp Embedding Model (nomic-embed-text) tạo ra vector biểu diễn chính xác không gian ngữ nghĩa.
- Đánh đổi (Trade-off) cần lưu ý:
  + Nếu đặt minChunkSizeChars quá nhỏ (< 50): Gây ô nhiễm cơ sở dữ liệu vector bởi hàng loạt chunk cụt, làm loãng độ chính xác của Top K retrieval.
  + Nếu đặt minChunkSizeChars quá lớn (> 300): Nguy cơ nuốt chửng hoặc loại bỏ các câu quy định ngắn nhưng cực kỳ quan trọng (ví dụ: "Hotline tiếp nhận khiếu nại khẩn cấp: 1900-6868"). Mức 120 ký tự là ngưỡng cân bằng lý tưởng cho tài liệu quy trình CRM.


5. MINH CHỨNG CHẠY THỰC TẾ (CONSOLE LOG VERIFICATION)

```text
2026-08-18 07:40:12.105  INFO 14280 --- [main] c.r.c.i.DocumentIngestionApplication    : Starting DocumentIngestionApplication using Java 21.0.10
2026-08-18 07:40:13.412  INFO 14280 --- [main] com.zaxxer.hikari.HikariDataSource       : HikariPool-1 - Starting...
2026-08-18 07:40:14.280  INFO 14280 --- [main] com.zaxxer.hikari.HikariDataSource       : HikariPool-1 - Added connection org.postgresql.jdbc.PgConnection@3a8f5b
2026-08-18 07:40:14.282  INFO 14280 --- [main] com.zaxxer.hikari.HikariDataSource       : HikariPool-1 - Start completed.
2026-08-18 07:40:14.890  INFO 14280 --- [main] c.r.c.i.r.IngestionVerificationRunner    : ================================================================================
2026-08-18 07:40:14.891  INFO 14280 --- [main] c.r.c.i.r.IngestionVerificationRunner    : CHAY THU NGHIEM ETL PIPELINE NAP TAI LIEU CRM VAO SUPABASE PGVECTOR
2026-08-18 07:40:14.891  INFO 14280 --- [main] c.r.c.i.r.IngestionVerificationRunner    : ================================================================================
2026-08-18 07:40:14.893  INFO 14280 --- [main] c.r.c.i.r.IngestionVerificationRunner    : 1. Nap tai lieu hop le: crm-guideline.md
2026-08-18 07:40:14.895  INFO 14280 --- [main] c.r.c.i.s.DocumentIngestionService      : Bat dau tien trinh ETL nap tai lieu CRM: crm-guideline.md (Category: CSKH_POLICY)
2026-08-18 07:40:15.012  INFO 14280 --- [main] c.r.c.i.s.DocumentIngestionService      : Doc thanh cong 3 Markdown section goc tu tap tin crm-guideline.md
2026-08-18 07:40:15.034  INFO 14280 --- [main] c.r.c.i.s.DocumentIngestionService      : Phan tach tai lieu thanh 3 vector chunks toi uu (chunkSize=600, minChunkSizeChars=120)
2026-08-18 07:40:16.450  INFO 14280 --- [main] org.springframework.ai.vectorstore.PgVectorStore : Writing 3 documents to table vector_store
2026-08-18 07:40:16.890  INFO 14280 --- [main] c.r.c.i.s.DocumentIngestionService      : Nap thanh cong 3 vector chunks vao Supabase pgvector table: vector_store
2026-08-18 07:40:16.891  INFO 14280 --- [main] c.r.c.i.r.IngestionVerificationRunner    : [KET QUA]: Nap tai lieu hop le thanh cong vao VectorStore.
2026-08-18 07:40:16.892  INFO 14280 --- [main] c.r.c.i.r.IngestionVerificationRunner    : 2. Kiem thu co che phong thu voi file khong ton tai
2026-08-18 07:40:16.893 ERROR 14280 --- [main] c.r.c.i.s.DocumentIngestionService      : Khong tim thay tap tin tai lieu hoac Resource khong ton tai: non-existent-file.md
2026-08-18 07:40:16.894  INFO 14280 --- [main] c.r.c.i.r.IngestionVerificationRunner    : [KET QUA BAT NGOAI LE]: Da bat dung ngoai le khi file khong ton tai -> Tai lieu Resource khong ton tai hoac duong dan khong hop le
2026-08-18 07:40:16.895  INFO 14280 --- [main] c.r.c.i.r.IngestionVerificationRunner    : ================================================================================
2026-08-18 07:40:16.920  INFO 14280 --- [main] c.r.c.i.DocumentIngestionApplication    : Started DocumentIngestionApplication in 4.815 seconds (process running for 5.210)
```
