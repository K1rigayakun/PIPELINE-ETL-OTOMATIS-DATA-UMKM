# Monitoring dan Audit Kualitas Data UMKM Real-Time Berbasis Arsitektur Basis Data Hibrida

Sistem pemantauan dan audit kualitas data UMKM *real-time* yang menggabungkan **MongoDB 7** (*Raw Data Lake & Provenance*), **PostgreSQL 16** (*Clean Relational Warehouse 3NF*), **Apache Kafka KRaft + APScheduler** (*Micro-Batch Streaming & Orchestration*), **FastAPI** (*REST + WebSocket Gateway*), dan **Next.js / React** (*Real-Time Analytics Dashboard*).

Studi kasus integrasi data publik: **Katalog UMKM Karya Kreatif Indonesia (KKI) Bank Indonesia**, **Portal Satu Data Indonesia**, dan **OpenStreetMap Nominatim**.

---

## Status Pengembangan Saat Ini (Modul Backend, ETL & Dashboard)

Tahap ini menyelesaikan seluruh bagian **Backend, ETL Architecture, dan Real-Time Dashboard Lead** secara lengkap dan teruji, sambil menyediakan kontrak antarmuka (*Ports & Adapters*) serta direktori modul bagi anggota tim lainnya:

| Peran & Anggota | NIM | Direktori | Status |
|---|---|---|---|
| **Backend, ETL Architecture & Dashboard Lead** - Backend, ETL Architecture & Dashboard Lead | `CORE-LEAD` | `backend/`, `frontend/`, `docker-compose.yml`, `docs/` | **Selesai & Teruji** |
| **Data Modeling & PostgreSQL Lead** - Reza Pahlepi | `241712010` | `modules/postgres/` | Interface Ready (`PostgresWarehousePort`) |
| **NoSQL & MongoDB Lead** - Tegar Madya Shafwan | `241712002` | `modules/mongodb/` | Interface Ready (`MongoRawPort`) |
| **Streaming & Data Enrichment Engineer** - M. Fikri Ramadhan Sembiring | `241712027` | `modules/streaming/` | Interface Ready (`ExtractorPort`, `TransformPort`) |
| **QA, Rekonsiliasi & Dokumentasi** - Habil Rizky Tazir | `241712030` | `modules/qa/` | Interface Ready (`ReconciliationPort`) |

---

## Fitur Utama yang Sudah Berfungsi (Backend + ETL + Dashboard)

1. **Arsitektur Basis Data Hibrida & Kontrak Ports (`backend/app/core/contracts.py`)**:
   - Pemisahan tegas antara *Raw Data Lake* (MongoDB `raw_umkm_documents`, `source_metadata_logs`) dan *Clean Relational Warehouse* (PostgreSQL `umkm_clean`, `umkm_enrichment_log`, `etl_audit_log`, `rejected_records`, `dq_metrics_snapshot`).
   - `HybridStoreFacade` dengan mode `auto` yang otomatis terhubung ke PostgreSQL 16 & MongoDB 7 saat kontainer menyala, serta fallback ke `SandboxHybridStore` untuk demo dan pengujian lokal tanpa Docker.
2. **Orkestrator Pipeline ETL & Penjadwalan (`backend/app/orchestrator/`)**:
   - Eksekusi 4 tahap terkoordinasi: *Extract & Provenance Wrap* -> *Kafka/Async Event Bus* -> *Transform & DQ Audit* -> *Idempotent Load & WebSocket Broadcast*.
   - Terintegrasi dengan **APScheduler** (toggle aktif/jeda dan pengaturan interval dinamis) serta pemicu manual/replay micro-batch melalui API.
3. **Backend FastAPI + WebSocket (`/ws/live`) (`backend/app/api/v1/`)**:
   - Endpoint KPI ringkasan, tren *Data Quality Score* per batch, distribusi sektor & sumber MongoDB, live stream log pengayaan/penolakan, direktori UMKM + detail provenance cross-DB, riwayat audit run, dan metadata arsitektur.
4. **Dasbor Real-Time Next.js + Tailwind CSS + Recharts (`frontend/`)**:
   - Mengadopsi referensi desain analitik modern dengan palet warna `#1B365D` (Deep Navy), `#005A9C` (Ocean Blue), `#60C1E5` (Sky Cyan), dan `#A0E0EF` (Ice Cyan).
   - Empat tampilan utama: **Overview Monitoring**, **Direktori UMKM & Provenance**, **Orkestrator ETL & Audit**, dan **Arsitektur Hibrida**.
   - Terhubung *real-time* via WebSocket `/ws/live` dengan fallback REST polling 3 detik.

---

## Struktur Repositori

```text
PIPELINE-ETL-OTOMATIS-DATA-UMKM/
├── backend/                  # FastAPI, ETL Orchestrator, APScheduler, Ports & Adapters, Pytest
├── frontend/                 # Next.js 15, React 19, TypeScript, Tailwind CSS v4, Recharts, Lucide
├── modules/
│   ├── postgres/             # Ruang kerja modul PostgreSQL (Reza)
│   ├── mongodb/              # Ruang kerja modul MongoDB (Tegar)
│   ├── streaming/            # Ruang kerja modul Kafka, Scraper & Fuzzy/E.164 (Fikri)
│   └── qa/                   # Ruang kerja modul QA & Rekonsiliasi (Habil)
├── docs/
│   ├── architecture.md       # Desain arsitektur poliglot & batas kontrak modul
│   ├── api-contracts.md      # Spesifikasi endpoint REST & WebSocket
│   └── Proposal_Project_MSBD_UMKM.docx
├── testing/                  # Skrip verifikasi UI otomatis (Playwright)
├── docker-compose.yml        # Orkestrasi PostgreSQL 16, MongoDB 7, Kafka KRaft, Backend & Frontend
└── .env.example              # Template variabel lingkungan
```

---

## Cara Menjalankan Secara Lokal (Pengembangan & Demo)

### 1. Menjalankan Backend FastAPI
```bash
cd backend
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```
Dokumentasi Swagger API tersedia di `http://localhost:8000/docs`.

### 2. Menjalankan Frontend Next.js
```bash
cd frontend
npm install
npm run dev
```
Dasbor tersedia di `http://localhost:3000`.

### 3. Menjalankan Seluruh Stack via Docker Compose
```bash
cp .env.example .env
docker compose up -d --build
```

---

## Pengujian Otomatis

```bash
# Backend pytest (REST API, ETL Orchestrator, Scheduler, WebSocket)
cd backend
.\.venv\Scripts\pytest.exe -v

# Frontend production build check
cd frontend
npm run build
```

---

## Referensi Dokumentasi Internal
- [Desain Arsitektur Hibrida](docs/architecture.md)
- [Kontrak REST API & WebSocket](docs/api-contracts.md)
- [Proposal Capstone Project](docs/Proposal_Project_MSBD_UMKM.docx)
