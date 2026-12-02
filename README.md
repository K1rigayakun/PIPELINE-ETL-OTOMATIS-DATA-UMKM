<div align="center" id="top">

<a href="#arsitektur-pipeline">
  <img src="docs/assets/hero-banner.svg" alt="UMKM DataPulse Real-Time Hybrid ETL &amp; Data Quality Audit Banner" width="100%" />
</a>

<br />
<br />

<p>
  <img src="https://img.shields.io/badge/Python-3.11+-1B365D?style=for-the-badge&amp;logo=python&amp;logoColor=60C1E5" alt="Python 3.11+" />
  <img src="https://img.shields.io/badge/FastAPI-REST_%26_WS-005A9C?style=for-the-badge&amp;logo=fastapi&amp;logoColor=white" alt="FastAPI" />
  <img src="https://img.shields.io/badge/Next.js-16_Dashboard-0F2744?style=for-the-badge&amp;logo=nextdotjs&amp;logoColor=white" alt="Next.js" />
  <img src="https://img.shields.io/badge/Apache_Kafka-KRaft_Bus-1B365D?style=for-the-badge&amp;logo=apachekafka&amp;logoColor=A0E0EF" alt="Apache Kafka KRaft" />
  <img src="https://img.shields.io/badge/Supabase-PostgreSQL_16-005A9C?style=for-the-badge&amp;logo=supabase&amp;logoColor=3ECF8E" alt="Supabase PostgreSQL" />
  <img src="https://img.shields.io/badge/MongoDB-Atlas_%26_7-0B192C?style=for-the-badge&amp;logo=mongodb&amp;logoColor=47A248" alt="MongoDB Atlas" />
  <img src="https://img.shields.io/badge/Docker-Compose_Ready-005A9C?style=for-the-badge&amp;logo=docker&amp;logoColor=white" alt="Docker Compose" />
  <img src="https://img.shields.io/badge/Tests-299_Unit_%2B_8_Live-047857?style=for-the-badge&amp;logo=pytest&amp;logoColor=white" alt="Pytest Verified" />
</p>

<p>
  <img src="docs/assets/icons/pulse-dot.svg" width="13" height="13" align="absmiddle" alt="Live Status" />
  <strong>Cloud Hybrid Runtime Aktif:</strong> Supabase PostgreSQL + MongoDB Atlas + Apache Kafka KRaft (0 Orphan Records)
</p>

<p>
  <a href="#ringkasan-eksekutif">Ringkasan</a> &bull;
  <a href="#arsitektur-pipeline">Arsitektur Pipeline</a> &bull;
  <a href="#galeri-dashboard">Galeri UI</a> &bull;
  <a href="#fitur-utama">Fitur Inti</a> &bull;
  <a href="#quick-start">Quick Start</a> &bull;
  <a href="#pengujian-terintegrasi">Pengujian</a> &bull;
  <a href="#tim-dan-dokumentasi">Tim &amp; Docs</a>
</p>

</div>

<img src="docs/assets/divider-pulse.svg" width="100%" alt="" />

<h2 id="ringkasan-eksekutif">
  <img src="docs/assets/icons/activity.svg" width="22" height="22" align="absmiddle" alt="" />
  Ringkasan Eksekutif &amp; Skala Data Riil
</h2>

**UMKM DataPulse** adalah platform pemantauan, pengayaan (*enrichment*), dan audit kualitas data Usaha Mikro, Kecil, dan Menengah (UMKM) secara *real-time* menggunakan arsitektur **Basis Data Hibrida Poliglot**. Sistem memisahkan penyimpanan mentah (*Raw Data Lake & Provenance*) di **MongoDB Atlas / MongoDB 7** dari gudang data bersih ternormalisasi 3NF (*Clean Relational Warehouse*) di **Supabase / PostgreSQL 16**, dihubungkan oleh **Apache Kafka KRaft**, **APScheduler**, **FastAPI**, serta dasbor interaktif **Next.js**.

Dataset yang diproses bersumber dari integrasi data publik nyata Indonesia:
- **Katalog UMKM Karya Kreatif Indonesia (KKI) Bank Indonesia**: **1.159** profil UMKM terkurasi lintas 34 provinsi.
- **Portal Satu Data Indonesia (`data.go.id`)**: **18.085** rekaman izin/usaha UMKM (Kota Semarang &amp; Kota Malang) yang turut menjadi kolam referensi *Fuzzy Entity Enrichment*.
- **OpenStreetMap Nominatim Geocache**: **277** titik koordinat kota/kabupaten Indonesia tervalidasi batas geografis nasional.

<table>
  <thead>
    <tr>
      <th>Metrik Terverifikasi</th>
      <th>Nilai Produksi</th>
      <th>Keterangan Teknis</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td><strong>Total Entitas Sumber Unik</strong></td>
      <td><code>19.244 entitas</code></td>
      <td>1.159 KKI BI + 18.085 Satu Data Indonesia dimuat penuh ke Cloud</td>
    </tr>
    <tr>
      <td><strong>Golden Record Bersih (<code>umkm_clean</code>)</strong></td>
      <td><code>1.150 entitas</code></td>
      <td>Lolos gerbang kontak ITU-T E.164 (<code>+62</code>), normalisasi alamat &amp; 5 sektor baku</td>
    </tr>
    <tr>
      <td><strong>Karantina / Penolakan (<code>rejected_records</code>)</strong></td>
      <td><code>18.034 rekaman</code></td>
      <td>Rekaman Satu Data tanpa nomor telepon terisolasi lewat aturan <code>MANDATORY_CONTACT_E164</code></td>
    </tr>
    <tr>
      <td><strong>Jejak Pengayaan (<code>umkm_enrichment_log</code>)</strong></td>
      <td><code>2.566+ log</code></td>
      <td>Audit per-field hasil RapidFuzz (<code>&gt;= 0.65</code>), E.164, Nominatim, &amp; deduplikasi</td>
    </tr>
    <tr>
      <td><strong>Konsistensi Lintas Database</strong></td>
      <td><code>CONSISTENT (0 Orphan)</code></td>
      <td>Verifikasi dua arah MongoDB Atlas &harr; Supabase PostgreSQL via <code>/api/v1/qa/reconcile</code></td>
    </tr>
    <tr>
      <td><strong>Cakupan Pengujian Otomatis</strong></td>
      <td><code>299 unit + 8 live + E2E</code></td>
      <td>Seluruh test unit/modul, live Kafka integration test, &amp; Playwright UI lulus</td>
    </tr>
  </tbody>
</table>

<img src="docs/assets/divider-pulse.svg" width="100%" alt="" />

<h2 id="arsitektur-pipeline">
  <img src="docs/assets/icons/layers.svg" width="22" height="22" align="absmiddle" alt="" />
  Arsitektur Pipeline Hibrida 5 Tahap
</h2>

<p align="center">
  <img src="docs/assets/pipeline-flow.svg" alt="Diagram Aliran Pipeline ETL Hibrida 5 Tahap" width="100%" />
</p>

<details>
<summary><strong>Lihat Diagram Topologi Struktural (Mermaid)</strong></summary>

```mermaid
flowchart LR
    S1["KKI Bank Indonesia (1.159)<br/>Satu Data Indonesia (18.085)<br/>Nominatim OSM (277)"] --> EX["ExtractorPort<br/>SHA-256 &amp; Metadata"]
    EX --> KF["Apache Kafka KRaft<br/>umkm.raw.events<br/>acks=all + Poison-Pill Guard"]
    KF --> MG[("MongoDB Atlas / 7<br/>Raw Data Lake<br/>$jsonSchema Validators")]
    KF --> TR["Transform &amp; DQ Engine<br/>RapidFuzz >= 0.65<br/>ITU-T E.164 (+62)"]
    TR --> PG[("Supabase / PostgreSQL 16<br/>5 Tabel 3NF + 6 Views<br/>RLS + fn_upsert_umkm_batch_jsonb")]
    MG --> QA["QA &amp; Reconciliation<br/>Zero-Orphan Audit + ZIP Backup"]
    PG --> QA
    PG --> API["FastAPI REST + WebSocket"]
    MG --> API
    API --> UI["Next.js Real-Time Dashboard"]
```

</details>

<img src="docs/assets/divider-pulse.svg" width="100%" alt="" />

<h2 id="galeri-dashboard">
  <img src="docs/assets/icons/preview.svg" width="22" height="22" align="absmiddle" alt="" />
  Galeri Pratinjau Dashboard (Terverifikasi Playwright)
</h2>

<table>
  <tr>
    <td width="50%" valign="top">
      <p align="center">
        <img src="docs/assets/screenshots/01-overview-dashboard.png" alt="Overview Real-Time Dashboard" width="100%" />
      </p>
      <p align="center"><strong>1. Live Overview Telemetry</strong><br /><sub>KPI Data Quality, grafik tren kelengkapan mentah vs bersih, distribusi sektor &amp; provinsi, serta feed log pengayaan real-time.</sub></p>
    </td>
    <td width="50%" valign="top">
      <p align="center">
        <img src="docs/assets/screenshots/02-umkm-directory-provenance.png" alt="Direktori Golden Record dan MongoDB Provenance" width="100%" />
      </p>
      <p align="center"><strong>2. Direktori Golden Record &amp; MongoDB Provenance</strong><br /><sub>Inspeksi lintas database side-by-side antara profil bersih PostgreSQL, riwayat pengayaan, dan JSON mentah MongoDB Atlas.</sub></p>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <p align="center">
        <img src="docs/assets/screenshots/03-etl-orchestrator.png" alt="Orkestrator ETL dan Rekonsiliasi Lintas DB" width="100%" />
      </p>
      <p align="center"><strong>3. Orkestrator ETL &amp; Rekonsiliasi Lintas DB</strong><br /><sub>Kontrol scheduler 15 detik, status Apache Kafka KRaft, rekonsiliasi 0 orphan, uji skala 600+ record, dan unduh arsip Backup ZIP SHA-256.</sub></p>
    </td>
    <td width="50%" valign="top">
      <p align="center">
        <img src="docs/assets/screenshots/04-architecture-modules.png" alt="Matriks Arsitektur Sistem Hibrida" width="100%" />
      </p>
      <p align="center"><strong>4. Arsitektur Hibrida &amp; Matriks Modul</strong><br /><sub>Pemetaan Ports &amp; Adapters seluruh 5 subsistem tim beserta status konektivitas live Supabase, MongoDB Atlas, dan Kafka.</sub></p>
    </td>
  </tr>
</table>

<img src="docs/assets/divider-pulse.svg" width="100%" alt="" />

<h2 id="fitur-utama">
  <img src="docs/assets/icons/database.svg" width="22" height="22" align="absmiddle" alt="" />
  Kemampuan Inti &amp; Stack Teknologi
</h2>

<table>
  <thead>
    <tr>
      <th>Komponen / Modul</th>
      <th>Teknologi Utama</th>
      <th>Kemampuan Teknis</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td><strong>Streaming &amp; Konektor</strong><br /><code>modules/streaming/</code> &amp; <code>backend/app/connectors/</code></td>
      <td>Python, Requests, BS4, RapidFuzz</td>
      <td>Mendukung 3 mode provider: <code>streaming</code> (default 19.244 entitas riil KKI BI + Satu Data + Nominatim), <code>kki</code> (live HTML scraper terisolasi Stage 1-6), dan <code>sandbox</code>.</td>
    </tr>
    <tr>
      <td><strong>Event Streaming Bus</strong><br /><code>backend/app/orchestrator/kafka_bus.py</code></td>
      <td>Apache Kafka 3.7 (KRaft), <code>confluent-kafka</code></td>
      <td>Producer idempoten (<code>acks=all</code>, delivery callback), consumer dengan <em>assignment wait</em>, isolasi <em>poison pill</em>, <em>manual offset commit</em> pasca-proses, serta health probe non-blocking.</td>
    </tr>
    <tr>
      <td><strong>Raw Data Lake (NoSQL)</strong><br /><code>modules/mongodb/</code></td>
      <td>MongoDB Atlas / MongoDB 7, PyMongo Pool</td>
      <td>3 koleksi (<code>raw_umkm_documents</code>, <code>source_metadata_logs</code>, <code>raw_umkm_quarantine</code>), validator <code>$jsonSchema</code>, upsert idempoten <code>UpdateOne</code>, dan 7 pipeline agregasi.</td>
    </tr>
    <tr>
      <td><strong>Clean Warehouse (SQL)</strong><br /><code>modules/postgres/</code></td>
      <td>Supabase / PostgreSQL 16, <code>psycopg_pool</code></td>
      <td>5 tabel 3NF, 14+ indeks B-Tree, 6 views (<code>security_invoker = true</code>), stored procedure atomik <code>fn_upsert_umkm_batch_jsonb</code>, serta kebijakan RLS Supabase.</td>
    </tr>
    <tr>
      <td><strong>QA, Rekonsiliasi &amp; Backup</strong><br /><code>modules/qa/</code> &amp; <code>verify_restore_zip.py</code></td>
      <td>Pytest, ZIP SHA-256 Manifest</td>
      <td>Audit konsistensi dua arah via proyeksi cepat, validasi integritas restore ZIP 100%, deteksi anomali, dan benchmark skala.</td>
    </tr>
    <tr>
      <td><strong>API &amp; Frontend</strong><br /><code>backend/</code> &amp; <code>frontend/</code></td>
      <td>FastAPI WS, Next.js 16, React, Tailwind CSS</td>
      <td>REST + WebSocket telemetry live ke antarmuka responsif bebas emoji dengan filter wilayah/sektor, paginasi direktori, dan pelacakan lineage dokumen.</td>
    </tr>
  </tbody>
</table>

<img src="docs/assets/divider-pulse.svg" width="100%" alt="" />

<h2 id="quick-start">
  <img src="docs/assets/icons/terminal.svg" width="22" height="22" align="absmiddle" alt="" />
  Panduan Menjalankan Sistem
</h2>

<details open>
<summary><strong>Opsi A - Cloud Deployment: Supabase PostgreSQL + MongoDB Atlas + Kafka KRaft (Direkomendasikan)</strong></summary>

```bash
# 1. Salin template cloud dan isi SUPABASE_DB_URL serta MONGO_URI
cp .env.cloud.example .env

# 2. Inisialisasi skema, RLS, validator MongoDB, & muat 100% dataset riil (19.244 entitas)
./backend/.venv/Scripts/python.exe scripts/connect_cloud.py --init --seed-all

# 3. Jalankan Backend API, Kafka KRaft, & Frontend Dashboard dengan auto-restart
docker compose -f docker-compose.cloud.yml up -d --build
```
- Dashboard Next.js: `http://localhost:3000`
- Swagger API Docs: `http://localhost:8000/docs`
- Panduan lengkap kredensial, RLS, dan pooler IPv4 tersedia di [docs/cloud-setup.md](docs/cloud-setup.md).

</details>

<details>
<summary><strong>Opsi B - Full Stack Docker Lokal (PostgreSQL 16 + MongoDB 7 + Kafka KRaft + Web)</strong></summary>

```bash
cp .env.example .env
docker compose up -d --build
```
- Frontend Dashboard: `http://localhost:3000`
- FastAPI Swagger Docs: `http://localhost:8000/docs`
- PostgreSQL 16 (host port): `localhost:5433` (internal container `postgres:5432`)
- MongoDB 7: `localhost:27017`
- Apache Kafka KRaft: `localhost:29092` (internal container `kafka:9092`)

</details>

<details>
<summary><strong>Opsi C - Development Lokal (Backend &amp; Frontend Terpisah)</strong></summary>

```bash
# 1. Jalankan container infrastruktur lokal
docker compose up -d postgres mongodb kafka

# 2. Jalankan Backend FastAPI
cd backend
.\.venv\Scripts\uvicorn.exe app.main:app --reload --port 8000

# 3. Jalankan Frontend Next.js
cd frontend
npm run dev
```

</details>

### Ringkasan Endpoint API Utama

| Method &amp; Endpoint | Fungsi Utama | Sumber Data |
|---|---|---|
| `GET /api/v1/health` | Status kesehatan Supabase/Postgres, MongoDB, Kafka KRaft (non-blocking), dan scheduler | Multi-Komponen |
| `GET /api/v1/dashboard/overview` | Metrik KPI utama, completeness mentah vs bersih, rata-rata DQ score, dan batch terakhir | Warehouse + Lake |
| `GET /api/v1/umkm/{id_umkm}` | Golden record bersih, jejak log pengayaan field, dan dokumen raw provenance MongoDB | Cross-DB Join |
| `POST /api/v1/etl/trigger` | Memicu micro-batch ETL manual (`mixed`, `kki_bi`, atau `satu_data`) | Pipeline Orchestrator |
| `GET /api/v1/qa/reconcile` | Rekonsiliasi konsistensi dua arah dengan deteksi orphan &amp; audit per batch | QA Engine |
| `GET /api/v1/export/backup` | Unduh arsip backup ZIP (`sql` + `json` + `manifest.json` SHA-256 terverifikasi) | Backup Service |
| `WS /ws/live` | Aliran telemetry batch selesai real-time ke browser dashboard | FastAPI WebSocket |

<img src="docs/assets/divider-pulse.svg" width="100%" alt="" />

<h2 id="pengujian-terintegrasi">
  <img src="docs/assets/icons/shield.svg" width="22" height="22" align="absmiddle" alt="" />
  Pengujian &amp; Penjaminan Kualitas
</h2>

```powershell
# 1. Seluruh suite unit & kontrak (299 tests passed; live test terisolasi aman via marker & TEST_POSTGRES_DSN)
.\backend\.venv\Scripts\python.exe -m pytest backend/tests modules/streaming/tests modules/mongodb/tests modules/qa/tests modules/postgres/tests -v

# 2. Live integration tests Apache Kafka KRaft (8 tests passed terhadap localhost:29092)
.\backend\.venv\Scripts\python.exe -m pytest -m integration backend/tests/integration/test_kafka_live.py -v

# 3. Live integration tests PostgreSQL (hanya ke DB uji terisolasi, menolak DSN cloud secara default)
$env:TEST_POSTGRES_DSN="postgresql://umkm_admin:umkm_secret_password@localhost:5433/umkm_warehouse"
.\backend\.venv\Scripts\python.exe -m pytest modules/postgres/tests -v

# 4. Pengujian UI End-to-End Headless Playwright & validasi produksi Next.js
python testing/verify_ui_playwright.py
cd frontend && npm run build
```

<img src="docs/assets/divider-pulse.svg" width="100%" alt="" />

<h2 id="tim-dan-dokumentasi">
  <img src="docs/assets/icons/team.svg" width="22" height="22" align="absmiddle" alt="" />
  Tim Kontributor &amp; Dokumentasi Capstone
</h2>

<table>
  <thead>
    <tr>
      <th>Peran Arsitektur</th>
      <th>Anggota / Akun GitHub</th>
      <th>NIM</th>
      <th>Cakupan Modul</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td><strong>Backend, ETL Architecture &amp; Dashboard Lead</strong></td>
      <td><a href="https://github.com/K1rigayakun">@K1rigayakun</a></td>
      <td><code>241712042</code></td>
      <td><code>backend/</code>, <code>frontend/</code>, <code>scripts/connect_cloud.py</code>, Docker</td>
    </tr>
    <tr>
      <td><strong>Data Modeling &amp; PostgreSQL Lead</strong></td>
      <td>Reza Pahlepi (<a href="https://github.com/rezaaplvv">@rezaaplvv</a>)</td>
      <td><code>241712010</code></td>
      <td><code>modules/postgres/</code> (3NF, Views, JSONB UPSERT, RLS)</td>
    </tr>
    <tr>
      <td><strong>NoSQL &amp; MongoDB Lead</strong></td>
      <td>Tegar Madya Shafwan (<a href="https://github.com/Tegarmadya">@Tegarmadya</a>)</td>
      <td><code>241712002</code></td>
      <td><code>modules/mongodb/</code> (Data Lake, Validators, Agregasi)</td>
    </tr>
    <tr>
      <td><strong>Streaming &amp; Data Enrichment Engineer</strong></td>
      <td>M. Fikri Ramadhan Sembiring (<a href="https://github.com/FikriYuzaki">@FikriYuzaki</a>)</td>
      <td><code>241712027</code></td>
      <td><code>modules/streaming/</code>, <code>backend/app/connectors/</code>, <code>transforms/</code>, Kafka Hardening</td>
    </tr>
    <tr>
      <td><strong>QA, Rekonsiliasi &amp; Dokumentasi</strong></td>
      <td>Habil Rizky Tazir (<a href="https://github.com/HabilRizky">@HabilRizky</a>)</td>
      <td><code>241712030</code></td>
      <td><code>modules/qa/</code>, Reconciler, Verifier Backup ZIP, Docs</td>
    </tr>
  </tbody>
</table>

<h3>
  <img src="docs/assets/icons/docs.svg" width="20" height="20" align="absmiddle" alt="" />
  Referensi Dokumen Proyek
</h3>

- [Panduan Koneksi Cloud Supabase + MongoDB Atlas](docs/cloud-setup.md)
- [Desain Arsitektur Hibrida](docs/architecture.md)
- [Kontrak REST API &amp; WebSocket](docs/api-contracts.md)
- [Laporan Teknis Akhir](docs/LAPORAN_TEKNIS_AKHIR.md) &bull; [Laporan DOCX](docs/LAPORAN_TEKNIS_AKHIR.docx)
- [Slide Presentasi Capstone PDF](docs/PRESENTASI_CAPSTONE_UMKM.pdf) &bull; [Proposal Capstone Project](docs/Proposal_Project_MSBD_UMKM.docx)
- [Laporan Audit &amp; Integrasi Kafka KRaft](docs/audit/STAGE_10B_KAFKA_LIVE_INTEGRATION_REPORT.md)
