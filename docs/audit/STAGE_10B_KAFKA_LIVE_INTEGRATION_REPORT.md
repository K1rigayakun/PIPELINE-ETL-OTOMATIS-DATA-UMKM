# STAGE 10B - KAFKA INFRASTRUCTURE & LIVE INTEGRATION REPORT

**Project:** Monitoring dan Audit Kualitas Data UMKM Real-Time Berbasis Arsitektur Basis Data Hibrida (PostgreSQL dan MongoDB) dengan Pipeline ETL Otomatis
**Repository:** `c:\fikri-kki-scraper\PIPELINE-ETL-OTOMATIS-DATA-UMKM`
**Branch:** `feature/fikri-kki-scraper`
**Stage:** Stage 10B - Kafka Infrastructure & Live Integration
**Verdict:** **PASS WITH LIMITATIONS** *(Live Kafka 3.7.0 integration verified 8/8 across two consecutive runs and 271/271 full suite passing; fresh cold-broker restart followed by complete live suite after the consumer timing fix has not yet been directly tested)*

---

## 1. Executive Summary

Stage 10B mengonfigurasi infrastruktur dual-listener Apache Kafka KRaft pada `docker-compose.yml` (`PLAINTEXT://kafka:9092` untuk komunikasi antar-container dan `PLAINTEXT_HOST://localhost:29092` untuk host-side backend & integration tests), menyelaraskan konfigurasi host pada `.env.example` dan `backend/app/core/config.py`, memisahkan integration tests dari default offline suite melalui marker `@pytest.mark.integration` di `backend/pyproject.toml`, serta memverifikasi suite uji live `backend/tests/integration/test_kafka_live.py` terhadap broker Apache Kafka 3.7.0 yang berjalan sehat di Docker Desktop.

Pada eksekusi live awal, ditemukan kegagalan `7 passed, 1 failed` pada `test_live_consumer_receives_raw_umkm_document` (`assert len(consumed) == 1`, aktual `0`). Investigasi mengidentifikasi **consumer partition-assignment timing race** pada `EventBusOrchestrator.consume_messages_sync` (`backend/app/orchestrator/kafka_bus.py`): poll kosong selama proses subscription/rebalance awal yang asinkron sebelumnya menghabiskan batas `max_empty_polls` sebelum partisi di-assign.

Perbaikan minimal berupa penambahan `assignment_timeout_seconds: float = 15.0` dan penanganan empty-poll sadar-assignment (`consumer.assignment()`) telah diterapkan di `backend/app/orchestrator/kafka_bus.py` bersama 2 unit regression test baru di `backend/tests/test_kafka_bus.py`. Setelah perbaikan:
- Targeted failing test diulang 5 kali berturut-turut: **5/5 PASSED**.
- Full live Kafka integration suite dijalankan 2 kali berturut-turut: **Run 1: 8 passed**, **Run 2: 8 passed**.
- Kafka bus regression suite (`tests/test_kafka_bus.py`): **18 passed, 1 warning**.
- Default offline regression suite (`pytest -v`): **263 passed, 8 deselected, 1 warning**.
- Complete suite (`pytest -m "integration or not integration" -v`): **271 passed, 0 failed, 1 warning** *(warning deprecation Starlette pre-existing pada `fastapi/testclient.py`, bukan kegagalan test)*.

---

## 2. Environment & Preflight Check

1. **Git branch & pre-existing changes:**
   - Branch aktif: `feature/fikri-kki-scraper`.
   - Perubahan pre-existing `backend/requirements.txt` serta seluruh artifak Stage 1–10A dipertahankan utuh; tidak ada `git add`, `commit`, `push`, `merge`, `checkout`, `stash`, `reset`, atau `rebase`.
2. **Docker Desktop & Kafka Broker Environment (Live Verification):**
   - Docker Desktop berjalan pada host Windows.
   - Apache Kafka broker versi **3.7.0** berjalan dalam status **healthy**.
   - Internal container listener `kafka:9092` terverifikasi.
   - Host listener `localhost:29092` terverifikasi melalui `Test-NetConnection`.
   - Broker API & metadata (`list_topics`, produce/flush, consume, offset commit) berhasil diverifikasi terhadap container berjalan.
3. **Python & Kafka client check (`backend/.venv`):**
   - Python `3.12.10`, pytest `8.4.2`, dan `confluent_kafka` terpasang dan terhubung ke listener host `localhost:29092`.

---

## 3. Docker Compose Dual-Listener Analysis

### Kondisi Sebelum Stage 10B (`docker-compose.yml`)
- Service `kafka` (`apache/kafka:3.7.0`, container `umkm-kafka`) hanya memiliki satu listener:
  - `ports: ["9092:9092"]`
  - `KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093`
  - `KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092`
  - `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT`
  - **Masalah:** Backend dan test yang dijalankan di host Windows (`localhost`) menerima metadata advertised listener `kafka:9092` yang tidak dapat di-resolve dari luar jaringan Docker.
- Service `backend` memiliki `KAFKA_ENABLED: ${KAFKA_ENABLED:-true}` secara default saat dijalankan lewat Compose.

### Kondisi Sesudah Stage 10B (`docker-compose.yml`)
1. **Dual-Listener KRaft pada `services.kafka`:**
   - `ports`: `["29092:29092"]` (host terhubung ke `localhost:29092`; jaringan internal container memakai `kafka:9092`).
   - `KAFKA_LISTENERS: PLAINTEXT://:9092,PLAINTEXT_HOST://:29092,CONTROLLER://:9093`
   - `KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092`
   - `KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT`
   - `KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER`
   - `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT`
   - `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"`
   - `healthcheck`: `/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list || exit 1`.
2. **Keamanan Opt-In pada `services.backend`:**
   - `KAFKA_BOOTSTRAP_SERVERS: kafka:9092` (jalur internal container).
   - `KAFKA_ENABLED: ${KAFKA_ENABLED:-false}` agar mode Sandbox dan KKI non-Kafka tetap opt-in dan tidak bergantung pada Kafka.
   - `depends_on` pada `backend` tetap hanya `postgres` dan `mongodb` (tidak mewajibkan `kafka` saat startup).
   - Service `postgres`, `mongodb`, `frontend`, dan `volumes` tidak disentuh.

---

## 4. Configuration Consistency Review & Consumer Timing Fix

### A. Konsistensi Konfigurasi

| Komponen / File | Pengaturan Sebelum | Pengaturan Sesudah | Tujuan & Konsistensi |
| :--- | :--- | :--- | :--- |
| `docker-compose.yml` (`kafka`) | `9092:9092`, advertised `PLAINTEXT://kafka:9092` | `29092:29092`, dual listener `PLAINTEXT://kafka:9092` + `PLAINTEXT_HOST://localhost:29092` | Komunikasi container (`kafka:9092`) dan host (`localhost:29092`) terpisah bersih |
| `docker-compose.yml` (`backend`) | `KAFKA_BOOTSTRAP_SERVERS: kafka:9092`, `KAFKA_ENABLED: ${KAFKA_ENABLED:-true}` | `KAFKA_BOOTSTRAP_SERVERS: kafka:9092`, `KAFKA_ENABLED: ${KAFKA_ENABLED:-false}` | Jalur internal `kafka:9092`, Kafka tetap opt-in |
| `.env.example` | `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`, `KAFKA_ENABLED=false` | `KAFKA_BOOTSTRAP_SERVERS=localhost:29092`, `KAFKA_ENABLED=false` | Host-side backend & test mengarah ke `PLAINTEXT_HOST` (`localhost:29092`) |
| `backend/app/core/config.py` | `kafka_bootstrap_servers = "localhost:9092"`, `kafka_enabled = False` | `kafka_bootstrap_servers = "localhost:29092"`, `kafka_enabled = False` | Default `Settings` selaras dengan `.env.example` |
| `backend/pyproject.toml` | Belum ada marker `integration` maupun filter `addopts` | `markers = ["integration: ..."]`, `addopts = "-m 'not integration'"` | Default `pytest` tetap offline; `-m integration` menjalankan live tests |

### B. Original Failure, Root Cause & Consumer Timing Fix (`backend/app/orchestrator/kafka_bus.py`)
- **Original Live Failure:** Pada eksekusi awal `pytest tests/integration/test_kafka_live.py -v -m integration`, hasil menunjukkan **7 passed, 1 failed** pada `test_live_consumer_receives_raw_umkm_document` (`assert len(consumed) == 1`, aktual `0`), walaupun `_publish_kafka_sync([doc])` mengembalikan `1`.
- **Root Cause:** Subscription consumer dan partition assignment di `confluent_kafka` berjalan asinkron. Inisialisasi coordinator/rebalance pada broker dingin dapat menunda assignment partisi. Sebelumnya, `consume_messages_sync` langsung menambah counter `empty_polls += 1` setiap kali `poll()` mengembalikan `None` saat partisi belum di-assign, sehingga `max_empty_polls` habis dan consumer keluar sebelum menerima partisi.
- **Perbaikan di `backend/app/orchestrator/kafka_bus.py`:**
  - Menambahkan parameter `assignment_timeout_seconds: float = 15.0` (divalidasi `> 0`) pada `EventBusOrchestrator.__init__`.
  - Menambahkan penanganan empty-poll sadar-assignment pada `consume_messages_sync` (`getattr(consumer, "assignment", None)`): selama consumer belum menerima assignment dan waktu tunggu belum melewati `assignment_deadline`, poll `None` tidak menghabiskan `max_empty_polls`; setelah deadline habis tanpa assignment, loop tetap keluar secara terikat (`bounded wait`) agar consumer tidak menggantung selamanya.
  - Seluruh logika pemrosesan pesan, manual commit setelah `message_handler`, penanganan poison pill (`commit_poison_pills=False`), dan `shutdown()` tetap dipertahankan utuh.
- **Regression Coverage di `backend/tests/test_kafka_bus.py`:** Ditambahkan 2 test deterministik: `test_consumer_waits_for_partition_assignment_before_counting_empty_polls` dan `test_consumer_exits_cleanly_when_assignment_timeout_expires`.

---

## 5. Kafka Container Startup & Listener Verification

- **Status:** **PASS**
- **Detail Terverifikasi:** Docker Desktop aktif pada Windows, container Kafka **3.7.0** berjalan dan berstatus **healthy**, internal listener `kafka:9092` terverifikasi, host listener `localhost:29092` terverifikasi menggunakan `Test-NetConnection`, dan broker API merespons normal.

---

## 6. Live Broker Connectivity Test Results

- **Test:** `test_live_broker_connectivity_and_metadata`
- **Status:** **PASS** (2/2 consecutive live suite runs)
- **Verifikasi:** Baik `probe_broker()` sinkron maupun `async_probe_broker()` asinkron terhubung ke `localhost:29092` dengan `mode == "kafka_kraft"` dan status `"Kafka KRaft terhubung"`.

---

## 7. Live Producer Delivery & Flush Results

- **Test:** `test_live_producer_delivery_and_flush`
- **Status:** **PASS** (2/2 consecutive live suite runs)
- **Verifikasi:** Hardened producer (`enable.idempotence=True`, `acks=all`, `retries=3`) mengirimkan `RawUmkmDocument`, memperoleh delivery callback sukses (`_publish_kafka_sync == 1`), melewati validasi `flush()`, dengan `last_error is None`.

---

## 8. Live Consumer Delivery Results

- **Tests:** `test_live_consumer_receives_raw_umkm_document` & `test_live_end_to_end_publish_and_consume_batch`
- **Status:** **PASS** (`test_live_consumer_receives_raw_umkm_document` **5/5 PASS** saat diulang 5 kali; keduanya **PASS** pada 2/2 consecutive live suite runs)
- **Verifikasi:** Consumer Kafka nyata menunggu assignment partisi, menerima JSON payload, memvalidasi schema `RawUmkmDocument`, dan memverifikasi `source_id`, `_id`, `raw_payload`, `events_published == 1`, serta `events_consumed == 1`.

---

## 9. Manual Offset Commit Results

- **Test:** `test_live_manual_offset_commit_prevents_reread`
- **Status:** **PASS** (2/2 consecutive live suite runs)
- **Verifikasi:** Consumer kedua dalam `group.id` yang sama tidak membaca ulang pesan yang offset-nya sudah di-commit secara manual (`enable.auto.commit=False`).

---

## 10. Processing Failure Non-Commit Results

- **Test:** `test_live_processing_failure_does_not_commit_offset`
- **Status:** **PASS** (2/2 consecutive live suite runs)
- **Verifikasi:** Ketika `message_handler` melempar exception (`RuntimeError`), exception diteruskan tanpa melakukan commit offset, sehingga consumer berikutnya pada `group.id` yang sama menerima pesan ulang (*redelivery*).

---

## 11. Poison Pill Handling Results

- **Test:** `test_live_poison_pill_isolated_and_not_committed`
- **Status:** **PASS** (2/2 consecutive live suite runs)
- **Verifikasi:** Payload JSON rusak (`b"{invalid-json-poison-pill"`) memicu `poison_pill_count >= 1`, mengisi `last_poison_pills`, dan tidak di-commit ketika `commit_poison_pills=False`.

---

## 12. Kafka Disabled / In-Memory Mode Verification

- **Test:** `test_live_kafka_disabled_uses_in_memory_bus`
- **Status:** **PASS** (2/2 consecutive live suite runs)
- **Verifikasi:** `EventBusOrchestrator("localhost:29092", topic, kafka_enabled=False)` menggunakan `in_memory_bus` secara aman tanpa bergantung pada broker eksternal.

---

## 13. Offline Regression & Full Suite Results

Seluruh suite unit/contract dan full suite dijalankan setelah perbaikan consumer timing:
- **Kafka bus regression suite (`pytest tests/test_kafka_bus.py -v`):** **`18 passed, 1 warning`** (16 existing + 2 regression tests untuk pre-assignment empty-poll wait dan assignment timeout exit).
- **Default offline regression suite (`pytest -v` dengan `addopts = "-m 'not integration'"`):** **`263 passed, 8 deselected, 1 warning`**.
- **Complete suite offline + live (`pytest -m "integration or not integration" -v`):** **`271 passed, 0 failed, 1 warning`**.
- **Catatan warning:** 1 warning yang muncul adalah pre-existing `StarletteDeprecationWarning` (`Using httpx with starlette.testclient is deprecated; install httpx2 instead.`) dari `fastapi/testclient.py`; bukan warning baru dan bukan kegagalan test.

---

## 14. Files Modified / Created (Stage 10B)

1. `docker-compose.yml` *(Modified)* - dual-listener Kafka KRaft (`kafka:9092` internal, `localhost:29092` host), `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"`, `backend` `KAFKA_ENABLED: ${KAFKA_ENABLED:-false}`.
2. `.env.example` *(Modified)* - `KAFKA_BOOTSTRAP_SERVERS=localhost:29092` beserta komentar listener host vs container.
3. `backend/app/core/config.py` *(Modified)* - default `Settings.kafka_bootstrap_servers = "localhost:29092"`.
4. `backend/pyproject.toml` *(Modified)* - registrasi marker `integration` dan `addopts = "-m 'not integration'"`.
5. `backend/app/orchestrator/kafka_bus.py` *(Modified)* - penambahan `assignment_timeout_seconds = 15.0` dan penanganan empty-poll sadar-assignment di `consume_messages_sync`.
6. `backend/tests/test_kafka_bus.py` *(Modified)* - penambahan 2 regression tests pre-assignment & assignment timeout.
7. `backend/tests/integration/__init__.py` *(Created)* - package marker folder integration tests.
8. `backend/tests/integration/test_kafka_live.py` *(Created)* - 8 live integration tests terisolasi (unique topic/group UUID).
9. `docs/audit/STAGE_10B_KAFKA_LIVE_INTEGRATION_REPORT.md` *(Updated)* - laporan verifikasi akhir Stage 10B ini.

---

## 15. Exact Test Commands and Outputs

### A. Targeted Failing Live Test Repeated 5 Times
```text
Command: for ($i=1; $i -le 5; $i++) { .\.venv\Scripts\pytest.exe tests/integration/test_kafka_live.py -k test_live_consumer_receives_raw_umkm_document -v -m integration }
Result : 5/5 PASSED (2.19s, 0.66s, 0.61s, 0.78s, 0.74s)
```

### B. Full Live Kafka Integration Suite (2 Consecutive Runs)
```text
Command: .\.venv\Scripts\pytest.exe tests/integration/test_kafka_live.py -v -m integration
Run 1  : 8 passed in 8.11s (0 failed, 0 skipped)
Run 2  : 8 passed in 8.71s (0 failed, 0 skipped)
```

### C. Kafka Bus Regression Suite
```text
Command: .\.venv\Scripts\pytest.exe tests/test_kafka_bus.py -v
Result : 18 passed, 1 warning in 2.42s
```

### D. Default Offline Regression Suite
```text
Command: .\.venv\Scripts\pytest.exe -v
Collected: 271 items / 8 deselected / 263 selected
Result   : 263 passed, 8 deselected, 1 warning in 3.04s
```

### E. Complete Suite (Offline + Live Integration)
```text
Command: .\.venv\Scripts\pytest.exe -m "integration or not integration" -v
Collected: 271 items
Result   : 271 passed, 0 failed, 1 warning in 10.69s
Warning  : StarletteDeprecationWarning: Using `httpx` with `starlette.testclient` is deprecated; install `httpx2` instead.
```

---

## 16. Remaining Risks, Limitations & Audit Findings

1. **Cold-Broker Restart Limitation:** Live Kafka integration telah terverifikasi pada broker Kafka 3.7.0 yang sudah berjalan sehat, namun skenario **fresh cold-broker restart** (misalnya volume bersih / inisialisasi awal `__consumer_offsets`) yang langsung diikuti eksekusi lengkap live suite **belum diuji langsung setelah perbaikan timing**. Perilaku tunggu pre-assignment pada kondisi lambat telah dicakup secara deterministik oleh unit regression test di `tests/test_kafka_bus.py`.
2. **AUD-02 (Low Severity - Optional Future Improvement):** Belum ada negative unit test eksplisit pada `tests/test_kafka_bus.py` yang menguji bahwa `assignment_timeout_seconds <= 0` memicu `ValueError` (guard runtime sudah ada di `EventBusOrchestrator.__init__`).
3. **AUD-03 (Low Severity - Dev Broker Topic Accumulation):** Integration test pada `tests/integration/test_kafka_live.py` membuat topic unik (`umkm.test.live.<hex>`) via auto-create tanpa menghapusnya setelah test selesai; isolasi test tetap terjaga, namun topic kosong dapat menumpuk pada broker development hingga volume di-reset.

---

## 17. Stage 10B Acceptance Verdict

**VERDICT: `PASS WITH LIMITATIONS`**

- **Terverifikasi Lulus:** Infrastruktur dual-listener KRaft (`kafka:9092` internal & `localhost:29092` host), konsistensi `.env.example` / `config.py` / `pyproject.toml`, consumer partition-assignment timing fix pada `kafka_bus.py`, **5/5** repeated targeted live test, **2× 8/8** full live Kafka integration suite, **18/18** Kafka bus regression tests, **263/263** offline regression tests, serta **271/271** complete suite tanpa test gagal.
- **Limitasi Tersisa:** Fresh cold-broker restart diikuti eksekusi penuh live suite belum diuji langsung pasca-perbaikan timing, serta temuan minor opsional AUD-02 dan AUD-03.

---

## 18. Readiness Assessment for Next Stage

1. **Stage 10 (Kafka Streaming):** Siap digunakan secara opt-in (`KAFKA_ENABLED=false` default, `KAFKA_ENABLED=true` terverifikasi live dengan Kafka KRaft 3.7.0).
2. **Stage 9B (Live Hybrid DB Integration):** Masih berstatus **BLOCKED** menunggu DDL PostgreSQL (`modules/postgres/*.sql`) dan init script MongoDB (`modules/mongodb/*.js`) dari anggota tim penanggung jawab skema database.
3. **Mode Offline & Sandbox / KKI Non-Kafka:** Sepenuhnya aman (`263 passed, 0 failed`), tanpa dependensi Docker maupun Kafka aktif.

---

## 19. Git Safety Verification

- Branch aktif: `feature/fikri-kki-scraper` (selaras dengan `origin/feature/fikri-kki-scraper`).
- Tidak ada file yang di-stage (`git diff --cached --stat` kosong), tidak ada commit, push, merge, checkout, stash, reset, atau rebase.
- `git diff --check` bersih (`exit code 0`).
- Perubahan pre-existing `backend/requirements.txt` tetap utuh.
