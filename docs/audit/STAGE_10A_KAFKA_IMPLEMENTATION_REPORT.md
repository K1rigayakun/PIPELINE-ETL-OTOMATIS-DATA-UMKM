# Stage 10A — Kafka Producer Hardening & Consumer Implementation Report

- **Proyek**: Monitoring dan Audit Kualitas Data UMKM Real-Time Berbasis Arsitektur Basis Data Hibrida (PostgreSQL dan MongoDB) dengan Pipeline ETL Otomatis
- **Branch**: `feature/fikri-kki-scraper`
- **Status**: `ACCEPTED` (Offline-first; seluruh pengujian lulus dengan mock Producer/Consumer tanpa memerlukan broker Docker live)

---

## 1. Executive Summary

Stage 10A menyelesaikan celah kritikal dan risiko tinggi yang ditemukan pada Stage 10 Audit (`KFK-01`, `KFK-02`, `KFK-04`, `KFK-05`, `KFK-06`, `KFK-07`) secara offline-first:
- `EventBusOrchestrator` (`backend/app/orchestrator/kafka_bus.py`) kini mengimplementasikan **Kafka Producer yang terverifikasi delivery-nya** serta **Kafka Consumer nyata (`confluent_kafka.Consumer`)** dengan manual offset commit, `group.id` dari konfigurasi, dan penanganan poison pill.
- Jalur `kafka_enabled=True` tidak lagi menggunakan local in-memory queue secara diam-diam saat broker aktif, sedangkan mode `kafka_enabled=False` tetap mempertahankan perilaku in-memory fallback yang aman.
- Endpoint `GET /api/v1/health` (`backend/app/api/v1/health.py`) kini memanggil `await container.bus.async_probe_broker()` sehingga tidak memblokir event loop asyncio.
- Suite unit & integration test offline baru (`backend/tests/test_kafka_bus.py`) lulus 16/16, dan seluruh suite backend lulus **261/261** tanpa regresi.

---

## 2. Implementasi Producer

Diimplementasikan di `EventBusOrchestrator.build_producer_config()` dan `_publish_kafka_sync()` (`backend/app/orchestrator/kafka_bus.py`):
- **Konfigurasi keandalan**: `enable.idempotence=True`, `acks="all"`, `retries=3`, dan `socket.timeout.ms`.
- **Key & Serialisasi**: Key pesan memakai `doc.source_id.encode("utf-8")` dan payload JSON UTF-8 memakai `doc.model_dump(by_alias=True, mode="json")` (mempertahankan alias `_id` dan format ISO-8601).
- **Delivery callback & validasi `flush()`**:
  - Setiap `produce()` mendaftarkan callback `on_delivery(err, msg)`.
  - Setelah `remaining = producer.flush(timeout=self.flush_timeout_seconds)`, producer memverifikasi tiga kondisi: tidak ada error callback (`delivery_errors`), `remaining == 0`, dan `delivered_count == len(docs)`.
  - Jika salah satu gagal, `KafkaDeliveryError` dinaikkan sehingga tidak ada *silent message loss*.

---

## 3. Implementasi Consumer

Diimplementasikan di `EventBusOrchestrator.build_consumer_config()` dan `consume_messages_sync()` (`backend/app/orchestrator/kafka_bus.py`):
- **Consumer Group & Config**: `group.id=self.group_id` (diteruskan dari `Settings.kafka_group_id` via `container.py`), `auto.offset.reset="earliest"`, `enable.auto.commit=False`.
- **Deserialisasi & Validasi**: Payload bytes/string divalidasi dengan `RawUmkmDocument.model_validate_json()`.
- **Lifecycle & Shutdown**: Polling berhenti saat `expected_count` tercapai, mencapai batas `max_empty_polls`, atau `shutdown()` (`threading.Event`) dipicu; `consumer.close()` selalu dipanggil di blok `finally`.

---

## 4. EventBus Integration

Pada `EventBusOrchestrator.publish_and_consume_batch()` (`backend/app/orchestrator/kafka_bus.py`):
- **`kafka_enabled=False`**: menggunakan `self._local_queue` (`in_memory_bus`), aman untuk pengembangan lokal dan mode Sandbox/KKI tanpa broker Kafka.
- **`kafka_enabled=True`**:
  - Jika `self.mode != "kafka_kraft"`, mencoba *auto-recovery* via `await self.async_probe_broker()`. Jika broker tetap unreachable, melempar `KafkaDeliveryError` (tidak diam-diam memakai antrean lokal sambil mengklaim Kafka aktif).
  - Menjalankan `_publish_kafka_sync(docs)` lalu `consume_messages_sync(len(docs))` melalui `asyncio.to_thread()`, memperbarui `events_published` dan `events_consumed` berdasarkan ack/konsumsi nyata.

---

## 5. Offset Management

- `enable.auto.commit` dimatikan (`False`).
- `consumer.commit(message=msg, asynchronous=False)` dipanggil **hanya setelah** validasi `RawUmkmDocument` dan eksekusi `message_handler(doc)` berhasil.
- Jika `message_handler` gagal (mis. error transform/downstream), exception langsung dinaikkan **tanpa** melakukan commit offset sehingga pesan tidak hilang.
- Untuk *poison pill* (JSON korup / gagal `ValidationError`), `poison_pill_count` bertambah, detail dicatat ke `last_poison_pills`, dan default-nya (`commit_poison_pills=False`) offset **tidak** di-commit.

---

## 6. Error Handling

- `KafkaDeliveryError`: dinaikkan saat broker unreachable saat `kafka_enabled=True`, error pada delivery callback, timeout `flush()` (`remaining > 0`), atau ketidaksesuaian jumlah ack.
- `KafkaConsumeError`: dinaikkan saat `msg.error()` non-EOF atau kegagalan batch consumer.
- Pada error batch Kafka, `self.mode` diturunkan ke `"in_memory_bus"` dan `self.last_error` dicatat; batch berikutnya akan mencoba *auto-recovery* lewat `async_probe_broker()`.

---

## 7. Health Check Changes

- `backend/app/api/v1/health.py`: memanggil `await container.bus.async_probe_broker()`.
- `async_probe_broker()` mengeksekusi `probe_broker()` di worker thread via `asyncio.to_thread()` dengan batas waktu `asyncio.wait_for()`, mencegah event loop FastAPI terblokir saat broker Kafka lambat atau mati.
- Kontrak `HealthResponse` tetap sama: `kafka_enabled=False` -> `"healthy"` (`"sandbox"`); `kafka_enabled=True` & broker mati -> `"degraded"` (`"sandbox"`).

---

## 8. Test Results

- **Stage 10A tests (`backend/tests/test_kafka_bus.py`)**:
  - Perintah: `.\.venv\Scripts\pytest.exe tests/test_kafka_bus.py -v`
  - Hasil: **16 collected, 16 passed, 0 failed, 0 skipped, 1 warning** (`StarletteDeprecationWarning` bawaan `fastapi.testclient`), **exit code 0** (`3.32s`).

---

## 9. Regression Results

- **Stage 1–9A regression tests**:
  - Perintah: `.\.venv\Scripts\pytest.exe tests/test_kki_scraper.py tests/test_kki_extractor_adapter.py tests/test_kki_basic_transformer.py tests/test_kki_enrichment.py tests/test_kki_matcher.py tests/test_kki_dqs.py tests/test_container_wiring.py tests/test_mongo_adapter.py tests/test_postgres_adapter.py tests/test_hybrid_store_facade.py -q`
  - Hasil: **238 passed, 0 failed, 0 skipped, 1 warning, exit code 0** (`2.11s`).
- **Full backend test suite**:
  - Perintah: `.\.venv\Scripts\pytest.exe -v`
  - Hasil: **261 passed, 0 failed, 0 skipped, 1 warning, exit code 0** (`4.13s`).

---

## 10. Known Limitations

- `docker-compose.yml` (`KFK-03`, `KFK-08`) belum diubah pada Stage 10A sehingga live test dari host ke `localhost:9092` dan `depends_on: kafka` masih menunggu Stage 10B.
- Topik `kafka_topic_enrich` (`umkm.enriched.events`) belum dipakai karena konsumsi utama `PipelineOrchestrator` saat ini berada pada fase raw micro-batch (`umkm.raw.events`).
- Model konsumsi saat ini masih terikat micro-batch di dalam `publish_and_consume_batch()` agar kompatibel dengan `PipelineOrchestrator` tanpa mengubah arsitektur sinkron `/api/v1/etl/trigger`.

---

## 11. Stage 10B Readiness

Implementasi kode aplikasi dan test unit/kontrak offline untuk Kafka Producer + Consumer sudah **siap untuk Stage 10B** (penyesuaian dual-listener & `depends_on` di `docker-compose.yml` + live KRaft integration test setelah disetujui oleh Core/Backend Lead).

---

## 12. Git Safety Verification

- Branch aktif tetap `feature/fikri-kki-scraper`.
- Perubahan pre-existing pada `backend/requirements.txt` tetap dipertahankan tanpa modifikasi.
- Tidak ada `git add`, `commit`, `push`, `merge`, `checkout`, `stash`, `reset`, maupun `rebase`.
