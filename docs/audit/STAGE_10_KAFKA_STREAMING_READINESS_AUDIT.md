# Stage 10 - Kafka Streaming Readiness Audit

- **Proyek**: Monitoring dan Audit Kualitas Data UMKM Real-Time Berbasis Arsitektur Basis Data Hibrida (PostgreSQL dan MongoDB) dengan Pipeline ETL Otomatis
- **Branch**: `feature/fikri-kki-scraper`
- **Jenis Pekerjaan**: READ-ONLY AUDIT (tanpa perubahan source code, konfigurasi, Docker, maupun test)
- **Waktu Audit**: 2026-12-02

---

## 1. Executive Summary

Audit terhadap infrastruktur Docker, modul orchestrator, konfigurasi aplikasi, serta cakupan pengujian menunjukkan bahwa **integrasi Apache Kafka pada repositori saat ini baru berada pada tahap *scaffold / producer-only side-channel***, bukan streaming pipeline penuh:

- Broker Apache Kafka KRaft (`apache/kafka:3.7.0`) sudah didefinisikan pada `docker-compose.yml` dan pustaka `confluent-kafka` (`>=2.6.0,<3.0.0`) sudah terpasang pada `.venv` backend.
- `EventBusOrchestrator` (`backend/app/orchestrator/kafka_bus.py`) memiliki mekanisme *probe* dan pengiriman pesan satu arah ke topik `umkm.raw.events`, namun **tidak memiliki Kafka Consumer sama sekali**. Seluruh data yang diproses tahap Transform pada `PipelineOrchestrator` tetap diambil dari `asyncio.Queue` in-memory lokal.
- Pada sisi infrastruktur, `docker-compose.yml` hanya mengiklankan listener internal `PLAINTEXT://kafka:9092` (memblokir koneksi backend lokal di host ke `localhost:9092`), `backend` belum bergantung pada healthcheck `kafka`, dan **belum ada satu pun unit/integration test** untuk `EventBusOrchestrator` atau serialisasi Kafka.
- Mode default aplikasi (`KAFKA_ENABLED=false` di `Settings` dan `.env.example`) tetap aman bagi mode `sandbox` maupun `kki` ketika broker Kafka tidak berjalan.

**Verdict: `BLOCKED`** *(untuk penggunaan streaming Kafka nyata pada arsitektur saat ini, hingga Consumer, keandalan Producer, listener Docker, dan cakupan test diimplementasikan pada Stage 10).*

---

## 2. Current Architecture

Alur pengiriman event saat ini berjalan melalui `PipelineOrchestrator.execute_micro_batch()` (`backend/app/orchestrator/pipeline_runner.py:72-74`):

```text
ExtractorPort.extract_batch()
  -> list[RawUmkmDocument] (in-memory)
  -> EventBusOrchestrator.publish_and_consume_batch(docs)   [backend/app/orchestrator/kafka_bus.py:51-72]
       ├── (Opsional, jika kafka_enabled=True & mode=="kafka_kraft")
       │     -> asyncio.to_thread(_publish_kafka_sync, docs)   # Producer fire-and-forget ke topic `umkm.raw.events`
       └── (Selalu dijalankan)
             -> self._local_queue.put(doc)                     # Antrean in-memory asyncio.Queue
             -> drain self._local_queue                        # Mengembalikan objek Python yang sama ke memory
  -> TransformPort.transform_batch(..., raw_docs=consumed_docs)
```

Eksposur status & observabilitas saat ini:
- `GET /api/v1/health` (`backend/app/api/v1/health.py:16-22,35-36`): memanggil `container.bus.probe_broker()`, melaporkan komponen `"kafka"` (`"connected"` jika `mode == "kafka_kraft"`, selain itu `"sandbox"`), dan menandai `overall = "degraded"` apabila `kafka_enabled=True` tetapi `probe_broker()` gagal.
- `GET /api/v1/etl/status` (`backend/app/api/v1/etl.py:25-28`): menampilkan `kafka_mode`, `kafka_topic_raw`, `events_published`, dan `events_consumed` (yang seluruhnya dihitung dari `self._local_queue`, bukan offset Kafka).

---

## 3. Infrastructure Readiness

Audit terhadap `docker-compose.yml` (`lines 36-79`) dan dependensi backend (`backend/requirements.txt:9`):

| Komponen | Kondisi Aktual | Status |
|---|---|---|
| **Kafka Image & Mode** | `apache/kafka:3.7.0` single-node KRaft (`broker,controller`), port `9092:9092`. | Siap di Docker |
| **Healthcheck Kafka** | `/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` setiap 15s (`retries: 5`). | Siap di Docker |
| **Client Library** | `confluent-kafka>=2.6.0,<3.0.0` tercantum di `backend/requirements.txt:9` dan `confluent_kafka` terverifikasi terpasang di `backend\.venv`. | Siap |
| **Advertised Listeners** | `KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092` (`docker-compose.yml:45`). | **Gap**: Tidak ada listener untuk host (`localhost:9092`). Koneksi backend lokal di luar Docker ke `localhost:9092` akan gagal saat metadata broker mengembalikan `kafka:9092`. |
| **Backend `depends_on`** | Service `backend` (`docker-compose.yml:74-78`) hanya bergantung pada `postgres` dan `mongodb` (`service_healthy`), **tidak** menyertakan `kafka`. | **Gap**: `backend` di Docker bisa start & menjalankan `probe_broker()` sebelum broker Kafka siap, memicu fallback permanen ke `in_memory_bus`. |
| **Inisialisasi Topic** | Belum ada script/init-container pembuat topik (`umkm.raw.events`, `umkm.enriched.events`). Bergantung pada auto-create topic default broker. | **Gap**: Partisi/retention/replication factor topik tidak dikelola eksplisit. |
| **Docker Compose Env Default** | `docker-compose.yml:72` menyetel `KAFKA_ENABLED: ${KAFKA_ENABLED:-true}` tanpa meneruskan `KAFKA_TOPIC_RAW`, `KAFKA_TOPIC_ENRICH`, atau `KAFKA_GROUP_ID`. | **Gap**: Default Docker langsung mengaktifkan Kafka meskipun consumer belum ada. |

---

## 4. Producer Readiness

Audit terhadap `EventBusOrchestrator._publish_kafka_sync()` dan `publish_and_consume_batch()` (`backend/app/orchestrator/kafka_bus.py:51-81`):

- **Yang sudah ada**:
  - Mengirim payload JSON UTF-8 (`doc.model_dump(by_alias=True, mode="json")`) sehingga alias `_id` dan timestamp ISO-8601 ter-serialize rapi.
  - Menggunakan `doc.source_id.encode("utf-8")` sebagai Kafka message key (menjaga ordering per entitas UMKM).
  - Menjalankan call sinkron `confluent_kafka.Producer` melalui `asyncio.to_thread()` agar tidak memblokir event loop.
- **Kekurangan & Risiko**:
  1. **Instansiasi Producer per batch**: `Producer({"bootstrap.servers": self.bootstrap_servers})` dibuat ulang setiap batch (`line 77`), tanpa reuse koneksi maupun penutupan/cleanup terstruktur.
  2. **Tidak ada Delivery Callback & Pemeriksaan `flush()`**: `producer.flush(timeout=3.0)` (`line 81`) mengembalikan jumlah pesan yang belum terkirim, tetapi nilai kembalian tersebut diabaikan dan tidak ada `on_delivery`/`callback` pada `producer.produce()`. Jika pengiriman gagal atau timeout, pesan hilang diam-diam (*silent message loss*) tanpa memicu exception atau fallback.
  3. **Belum ada konfigurasi keandalan Producer**: Tidak menyetel `enable.idempotence`, `acks="all"`, `retries`, atau `linger.ms`.
  4. **Fallback permanen tanpa auto-recovery**: Jika `_publish_kafka_sync` gagal sekali, `self.mode` diubah menjadi `"in_memory_bus"` (`line 58`). Setelah itu, meskipun broker Kafka pulih, `publish_and_consume_batch` tidak pernah mencoba Kafka lagi kecuali `probe_broker()` dipanggil ulang secara eksplisit.
  5. **Topic `kafka_topic_enrich` belum dipakai**: `Settings.kafka_topic_enrich` (`umkm.enriched.events`) ada di konfigurasi tetapi tidak diteruskan ke `EventBusOrchestrator` di `container.py:28-32`.

---

## 5. Consumer Readiness

Audit terhadap seluruh repositori `backend/`:

- **Implementasi Consumer**: **0% (Tidak Ada)**. Pencarian di `backend/app/` mengonfirmasi tidak ada penggunaan `confluent_kafka.Consumer`, `subscribe()`, `poll()`, ataupun deserialisasi balik `RawUmkmDocument` dari Kafka.
- **Consumer Group**: `Settings.kafka_group_id` (`umkm-etl-orchestrator`) didefinisikan di `config.py:32` dan `.env.example:30`, tetapi **tidak diteruskan** ke `EventBusOrchestrator` (`container.py:28-32`) dan tidak pernah dipakai.
- **Offset Management & Commit Strategy**: Belum ada (baik manual `commit(asynchronous=False)` maupun penanganan rebalance).
- **Retry, Failure Handling & DLQ**: Belum ada mekanisme retry consumer, penanganan poison pill / `ValidationError` JSON korup, maupun Dead Letter Queue (DLQ).
- **Idempotency Consumer**: Belum ada perlindungan terhadap pemrosesan ulang pesan Kafka (*at-least-once delivery* duplikat).
- **Konsumsi aktual**: `publish_and_consume_batch()` (`kafka_bus.py:60-72`) selalu memasukkan `docs` ke `self._local_queue` lalu langsung mengosongkannya; dengan kata lain, **data ETL saat ini tidak pernah dibaca dari Kafka**.

---

## 6. ETL Integration Readiness

- **Hubungan dengan `PipelineOrchestrator`** (`backend/app/orchestrator/pipeline_runner.py:72-74`):
  - `PipelineOrchestrator` memanggil `consumed_docs = await self.bus.publish_and_consume_batch(raw_docs)` secara sinkron di dalam `execute_micro_batch()` di bawah `self._run_lock` (`asyncio.Lock`).
  - Apabila pada Stage 10 consumer diintegrasikan ke dalam loop request-response `execute_micro_batch` (produce lalu consume micro-batch dalam satu run), kontrak `ExtractorPort`, `TransformPort`, `PipelineOrchestrator`, dan `HybridStoreFacade` **tidak perlu diubah**.
  - Sebaliknya, jika arsitektur diubah menjadi decoupled background consumer (worker terpisah dari `execute_micro_batch`), diperlukan refactoring besar pada `PipelineOrchestrator`, `EtlAuditLog`, `DqMetricsSnapshot`, dan `WebSocketManager` - yang saat ini akan melanggar kontrak API sinkron `POST /api/v1/etl/trigger` (`EtlTriggerResponse`).
- **Blocking call pada `GET /api/v1/health`** (`backend/app/api/v1/health.py:16` & `kafka_bus.py:35-49`):
  - `probe_broker()` memanggil `Producer(...).list_topics(timeout=1.5)` secara **sinkron** langsung di dalam route `async def get_health()`, berbeda dengan `store.probe_connections()` yang sudah dibungkus `asyncio.to_thread()`. Saat `kafka_enabled=True` dan broker unreachable, endpoint `/health` dapat memblokir event loop hingga ~1.5 detik.
- **Metrik `etl/status` belum akurat untuk Kafka**: `events_published` dan `events_consumed` bertambah berdasarkan antrean lokal, bahkan jika `_publish_kafka_sync` gagal lalu jatuh ke fallback.

---

## 7. Configuration & Safety

Audit terhadap `backend/app/core/config.py:28-32`, `.env.example:26-31`, dan `backend/app/core/container.py:28-32`:

- **Variabel tersedia**:
  - `kafka_enabled: bool = False` (`KAFKA_ENABLED=false`)
  - `kafka_bootstrap_servers: str = "localhost:9092"` (`KAFKA_BOOTSTRAP_SERVERS=localhost:9092`)
  - `kafka_topic_raw: str = "umkm.raw.events"` (`KAFKA_TOPIC_RAW=umkm.raw.events`)
  - `kafka_topic_enrich: str = "umkm.enriched.events"` *(belum dipakai di `container.py`)*
  - `kafka_group_id: str = "umkm-etl-orchestrator"` *(belum dipakai di `container.py`)*
- **Keamanan Startup & Mode Sandbox/KKI**:
  - Dengan default `kafka_enabled=False`, startup `lifespan` (`main.py:23`) langsung menyetel `in_memory_bus` tanpa menyentuh jaringan/broker. Baik `pipeline_provider="sandbox"` maupun `pipeline_provider="kki"` aman berjalan saat Kafka mati/tidak terpasang.
  - Saat `kafka_enabled=True` tetapi broker offline, `probe_broker()` menangkap exception (`kafka_bus.py:46-49`) dan fallback ke `in_memory_bus` sehingga startup **tidak crash**, namun `/api/v1/health` menandai status keseluruhan menjadi `"degraded"` (`health.py:35-36`).

---

## 8. Testing Status

Hasil pemeriksaan seluruh 10 file test di `backend/tests/`:

| Aspek Pengujian Kafka | Cakupan Saat Ini |
|---|---|
| Unit test `EventBusOrchestrator` (`probe_broker`, fallback, counter) | **0 tests** |
| Mock test `confluent_kafka.Producer` (key, payload JSON, `flush`, delivery error) | **0 tests** |
| Mock test `confluent_kafka.Consumer` (deserialisasi `RawUmkmDocument`, offset commit, poison pill) | **0 tests** |
| Round-trip JSON serialization `RawUmkmDocument` (`_id` alias + `datetime` UTC) | **0 tests** |
| Live Docker KRaft integration test | **0 tests** |

Seluruh **245 tests** yang ada saat ini berjalan dengan `kafka_enabled=False` (`in_memory_bus` lokal).

---

## 9. Findings dengan Severity

| ID | Severity | Lokasi | Temuan |
|---|---|---|---|
| **KFK-01** | **CRITICAL** | `backend/app/orchestrator/kafka_bus.py:51-72` | **Tidak ada Kafka Consumer**: `publish_and_consume_batch()` tidak pernah membaca pesan dari broker Kafka; stage Transform selalu menerima objek in-memory dari `_local_queue`. |
| **KFK-02** | **HIGH** | `backend/app/orchestrator/kafka_bus.py:74-81` | **Silent message loss pada Producer**: Tidak ada delivery callback dan return value `producer.flush(timeout=3.0)` (jumlah pesan gagal kirim) diabaikan; pesan yang gagal dikirim tidak memicu error/fallback. |
| **KFK-03** | **HIGH** | `docker-compose.yml:45,74-78` | **Kendala akses & startup Docker**: `KAFKA_ADVERTISED_LISTENERS` hanya memakai `kafka:9092` (memutus akses dari `localhost:9092`), dan `backend` tidak memiliki `depends_on: kafka: condition: service_healthy`. |
| **KFK-04** | **HIGH** | `backend/tests/` | **0% test coverage untuk Kafka**: Tidak ada unit test, mock Producer/Consumer test, round-trip `RawUmkmDocument` test, maupun failure/fallback test untuk `EventBusOrchestrator`. |
| **KFK-05** | **MEDIUM** | `backend/app/core/config.py:31-32`, `container.py:28-32` | **Konfigurasi terputus**: `kafka_group_id` dan `kafka_topic_enrich` ada di `Settings` & `.env.example`, tetapi tidak diteruskan ke `EventBusOrchestrator`. |
| **KFK-06** | **MEDIUM** | `backend/app/api/v1/health.py:16`, `kafka_bus.py:35-49` | **Blocking I/O di async route**: `probe_broker()` menjalankan `Producer.list_topics(timeout=1.5)` secara sinkron langsung di event loop `async def get_health()`. |
| **KFK-07** | **MEDIUM** | `backend/app/orchestrator/kafka_bus.py:53-58` | **Sticky fallback & Producer recreation**: Kegagalan sesaat mematikan mode `kafka_kraft` secara permanen sampai `probe_broker()` dipanggil lagi, dan instance `Producer` dibuat ulang setiap micro-batch. |
| **KFK-08** | **LOW** | `docker-compose.yml:36-57` | **Tidak ada inisialisasi topik eksplisit**: Topik `umkm.raw.events` & `umkm.enriched.events` bergantung pada auto-creation broker tanpa konfigurasi partisi/retention standar. |
| **KFK-09** | **INFO** | `backend/app/api/v1/etl.py:27-28`, `kafka_bus.py:60-70` | **Counter metrik**: `events_published` dan `events_consumed` menghitung item pada `_local_queue` in-memory, bukan konfirmasi ack broker/offset Kafka. |

---

## 10. Dependency dan Blocker

- **Blocker Teknis Internal (dapat dikerjakan offline tanpa menunggu Docker/rekan tim)**:
  1. Ketiadaan implementasi Kafka Consumer & deserialisasi `RawUmkmDocument` (KFK-01).
  2. Producer belum memeriksa delivery callback / hasil `flush()` (KFK-02).
  3. `kafka_group_id` belum diteruskan melalui `container.py` (KFK-05).
  4. Ketiadaan mock unit/integration tests untuk Producer, Consumer, dan fallback (KFK-04).
- **Dependency Infrastruktur (untuk eksekusi live broker)**:
  1. Penyesuaian dual-listener (`kafka:9092` internal + `localhost:9092` host) dan `depends_on: kafka` di `docker-compose.yml` (KFK-03) - perlu koordinasi dengan Core/Backend Lead sebelum mengubah `docker-compose.yml`.
  2. Catatan: Implementasi Kafka Stage 10A berbasis mock **tidak terblokir** oleh Stage 9B (DDL PostgreSQL/MongoDB dari rekan tim), karena bus event berada sebelum tahap persistensi dan sudah kompatibel dengan `SandboxHybridStore`.

---

## 11. Rekomendasi Urutan Implementasi Stage 10

Agar aman, deterministik, dan selaras dengan kontrak `PipelineOrchestrator` yang sudah stabil:

1. **Stage 10A - Producer/Consumer Hardening & Offline Mock Tests (Zero Docker Dependency)**:
   - Teruskan `group_id=settings.kafka_group_id` (dan opsional `topic_enrich`) dari `container.py` ke `EventBusOrchestrator`, dengan factory/adapter yang dapat di-inject untuk testing.
   - Perkuat Producer: delivery callback, verifikasi `remaining = producer.flush(...)` (`remaining > 0` melempar/mencatat error pengiriman), konfigurasi `enable.idempotence=True`, `acks="all"`, dan hitung `events_published` hanya saat pengiriman benar-benar sukses (atau catat fallback secara akurat).
   - Implementasikan micro-batch Consumer pada `EventBusOrchestrator` untuk mode `kafka_kraft`: subscribe/assign dengan `group.id`, consume pesan batch yang baru dipublish (berdasarkan korelasi `batch_id` / offset terkelola), validasi `RawUmkmDocument.model_validate_json()`, penanganan payload korup (skip + log error tanpa crash batch), serta manual `commit(asynchronous=False)` setelah validasi.
   - Bungkus `probe_broker()` pada `health.py` (atau sediakan `async_probe_broker()` via `asyncio.to_thread()`) agar tidak memblokir event loop.
   - Buat suite test offline lengkap (`test_kafka_bus.py`) menggunakan mock `Producer`/`Consumer`: round-trip `RawUmkmDocument`, delivery callback failure, consumer poison-pill handling, fallback ke `in_memory_bus`, dan integrasi dengan `PipelineOrchestrator` + `KKIBasicTransformer`.
2. **Stage 10B - Docker Compose Listener Fix & Live KRaft Verification (Setelah Approval)**:
   - Koordinasikan dengan Core/Backend Lead untuk menambah dual advertised listener pada `docker-compose.yml` + `depends_on: kafka: service_healthy`.
   - Tambahkan uji integrasi opt-in (`@pytest.mark.integration`) terhadap broker Kafka KRaft live (`umkm.raw.events`).

---

## 12. Verdict

**`BLOCKED`** *(untuk live Kafka streaming saat ini)*

**Alasan objektif**:
1. `EventBusOrchestrator` belum memiliki Kafka Consumer (KFK-01), sehingga data ETL tidak pernah mengalir keluar dari Kafka menuju tahap Transform.
2. Producer belum memverifikasi acknowledgment / sisa pesan pada `flush()` (KFK-02).
3. Konfigurasi listener `docker-compose.yml` belum mendukung koneksi host `localhost:9092` dan belum ada `depends_on` untuk `kafka` (KFK-03).
4. Cakupan pengujian Kafka saat ini **0%** (KFK-04).

Audit selesai. Implementasi Stage 10A dapat dimulai segera setelah rencana di atas disetujui.
