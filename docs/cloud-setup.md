# Panduan Koneksi Cloud: Supabase (PostgreSQL) & MongoDB (Atlas / Docker)

Proyek ini sudah dikonfigurasi penuh untuk berjalan menggunakan database cloud (**Supabase PostgreSQL** + **MongoDB Atlas**) maupun kombinasi hibrida (**Supabase Cloud** + **MongoDB Docker lokal**).

---

## Ringkasan Status Project Supabase Anda

Skema Clean Warehouse (`umkm_clean`, `umkm_enrichment_log`, `etl_audit_log`, `rejected_records`, `dq_metrics_snapshot`, 14 indeks B-Tree, 6 fungsi UPSERT, 6 view analitik, serta kebijakan RLS Supabase) sudah terpasang di project Supabase:

- **Project Name**: `UMKM DataPulse`
- **Project Ref**: `blrddorejwsqugdozjhz`
- **Region**: `ap-northeast-1`
- **API URL**: `https://blrddorejwsqugdozjhz.supabase.co`

> Database Supabase baru ini sengaja dibiarkan kosong terlebih dahulu agar saat pipeline ETL pertama kali dijalankan bersama MongoDB Anda, jumlah dokumen mentah MongoDB dan baris bersih PostgreSQL langsung sinkron 1:1 (0 orphan record).

---

## Langkah 1: Ambil Connection String Supabase

Buka Supabase Dashboard -> pilih project **UMKM DataPulse** (`blrddorejwsqugdozjhz`) -> klik tombol **Connect** di bagian atas -> tab **Connection String** -> **Type: URI**:

- Pilih mode **Session Pooler** (port `5432`, mendukung IPv4 dari Windows & Docker) atau **Transaction Pooler** (port `6543`):
  ```text
  postgresql://postgres.blrddorejwsqugdozjhz:<PASSWORD_DB_ANDA>@aws-0-ap-southeast-1.pooler.supabase.com:5432/postgres
  ```
  *(Salin host tepat sesuai yang tampil pada panel Connect Dashboard Anda, lalu ganti `[YOUR-PASSWORD]` dengan password database project Anda. Jika ada karakter spesial pada password, lakukan URL-encoding.)*

Catatan kompatibilitas bawaan kode:
- Backend (`PostgresAdapter`, `PostgresWarehouseService`, `QADataAdapter`) otomatis menambahkan `sslmode=require` untuk host `*.supabase.co` / `*.supabase.com` serta menonaktifkan server-side prepared statements (`prepare_threshold=None`) agar aman di port Pooler `6543` maupun `5432`.

---

## Langkah 2: Ambil Connection String MongoDB (Atlas atau Docker Lokal)

Pilih salah satu:

### Opsi A: MongoDB Atlas (Full Cloud)
1. Login ke [MongoDB Atlas](https://cloud.mongodb.com), buat cluster gratis (`M0 Free Tier`).
2. Pada menu **Security -> Database Access**, buat user database beserta password (misal role `Read and write to any database`).
3. Pada menu **Security -> Network Access**, tambahkan IP Anda saat ini (atau `0.0.0.0/0` untuk akses fleksibel dari lokal/Docker selama pengujian).
4. Pada **Database -> Connect -> Drivers (Python)**, salin URI SRV:
   ```text
   mongodb+srv://<ATLAS_USER>:<ATLAS_PASSWORD>@<CLUSTER>.mongodb.net/?retryWrites=true&w=majority&appName=umkm-datalake
   ```

### Opsi B: MongoDB Docker Lokal (Dikombinasikan dengan Supabase Cloud)
Jika MongoDB tetap memakai container lokal `umkm-mongodb`:
- Untuk skrip Python lokal: `MONGO_URI=mongodb://localhost:27017`
- Jika backend dijalankan di dalam Docker: `MONGO_URI=mongodb://host.docker.internal:27017`

---

## Langkah 3: Isi Berkas `.env`

Salin template cloud menjadi `.env` di root repositori (`.env` sudah dikecualikan di `.gitignore`):

```powershell
cd "M:\Project MSBD\PIPELINE-ETL-OTOMATIS-DATA-UMKM"
Copy-Item .env.cloud.example .env
```

Isi nilai berikut di dalam `.env`:

```env
STORAGE_MODE=hybrid
AUTO_INIT_SCHEMA=true

SUPABASE_DB_URL=postgresql://postgres.blrddorejwsqugdozjhz:<PASSWORD_DB_ANDA>@aws-0-ap-southeast-1.pooler.supabase.com:5432/postgres?sslmode=require
POSTGRES_DSN=postgresql://postgres.blrddorejwsqugdozjhz:<PASSWORD_DB_ANDA>@aws-0-ap-southeast-1.pooler.supabase.com:5432/postgres?sslmode=require
POSTGRES_SCHEMA=public

MONGO_URI=mongodb+srv://<ATLAS_USER>:<ATLAS_PASSWORD>@<CLUSTER>.mongodb.net/?retryWrites=true&w=majority&appName=umkm-datalake
MONGO_DB=umkm_datalake
```

---

## Langkah 4: Uji Koneksi, Inisialisasi Koleksi MongoDB & Muat Data Awal

Jalankan satu perintah skrip setup ini dari root proyek untuk menguji koneksi TLS ke Supabase + MongoDB Atlas, membuat koleksi validator + indeks di MongoDB Atlas, serta memuat 1.280 entitas UMKM riil (KKI BI + Satu Data Indonesia + Nominatim OSM) beserta uji rekonsiliasi 0 orphan:

```powershell
& ".\backend\.venv\Scripts\python.exe" scripts/connect_cloud.py --init --seed-size 1280
```

Jika hanya ingin menguji koneksi dan inisialisasi skema tanpa langsung mengisi data awal, jalankan tanpa `--seed-size`:

```powershell
& ".\backend\.venv\Scripts\python.exe" scripts/connect_cloud.py --init
```

---

## Langkah 5: Jalankan Aplikasi Terhubung ke Supabase + MongoDB

### Cara 1: Memakai Docker Compose Cloud (Backend + Frontend + Kafka KRaft)
Pastikan Docker lokal `postgres` & `mongodb` dimatikan agar port tidak bertumpuk, lalu jalankan stack cloud:

```powershell
docker compose down
docker compose -f docker-compose.cloud.yml up -d --build
```

### Cara 2: Menjalankan Langsung di Lokal Tanpa Container DB
Terminal 1 (Backend FastAPI):
```powershell
cd "M:\Project MSBD\PIPELINE-ETL-OTOMATIS-DATA-UMKM\backend"
& ".\.venv\Scripts\uvicorn.exe" app.main:app --host 0.0.0.0 --port 8000
```

Terminal 2 (Frontend Next.js):
```powershell
cd "M:\Project MSBD\PIPELINE-ETL-OTOMATIS-DATA-UMKM\frontend"
npm run dev
```

Setelah berjalan, buka `http://localhost:8000/api/v1/health` dan `http://localhost:3000`. Panel kesehatan akan menampilkan status **`Supabase PostgreSQL terhubung`** dan **`MongoDB Atlas terhubung`**.
