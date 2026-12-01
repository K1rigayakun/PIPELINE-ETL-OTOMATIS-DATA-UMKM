export type StorageMode = "hybrid" | "sandbox";

export interface HealthComponent {
  status: "connected" | "sandbox" | "degraded" | "offline";
  detail: string;
  latency_ms?: number | null;
}

export interface HealthResponse {
  status: "healthy" | "degraded";
  storage_mode: StorageMode;
  app_version: string;
  timestamp: string;
  components: Record<string, HealthComponent>;
}

export interface DashboardOverview {
  total_clean_umkm: number;
  total_raw_documents: number;
  avg_dq_score: number;
  raw_completeness_pct: number;
  dq_delta_vs_raw: number;
  enriched_fields_count: number;
  rejected_count: number;
  merged_count: number;
  rejected_and_merged_count: number;
  phone_validity_pct: number;
  avg_latency_ms: number;
  throughput_rps: number;
  last_batch_id: string | null;
  last_updated_at: string;
  storage_mode: StorageMode;
}

export interface DqMetricsSnapshot {
  snapshot_id: string;
  batch_id: string;
  raw_completeness_pct: number;
  clean_completeness_pct: number;
  phone_validity_pct: number;
  avg_dq_score: number;
  recorded_at: string;
}

export interface SectorBreakdownItem {
  sector: string;
  count: number;
  percentage: number;
  avg_dq_score: number;
}

export interface ProvinceBreakdownItem {
  provinsi: string;
  count: number;
  avg_dq_score: number;
}

export interface RawSourceItem {
  source_name: string;
  document_count: number;
  percentage: number;
}

export interface DashboardSectors {
  sectors: SectorBreakdownItem[];
  provinces: ProvinceBreakdownItem[];
  raw_sources: RawSourceItem[];
  total_clean: number;
  total_raw: number;
}

export type LogStatus = "ENRICHED" | "MERGED" | "REJECTED" | "CLEAN";

export interface LiveLogItem {
  log_id: string;
  timestamp: string;
  id_umkm: string;
  nama_usaha: string;
  action_description: string;
  field_name?: string | null;
  old_value?: string | null;
  new_value?: string | null;
  source_enricher: string;
  confidence_score?: number | null;
  status: LogStatus;
}

export interface UmkmCleanRecord {
  id_umkm: string;
  nama_usaha: string;
  nama_pemilik: string;
  kategori_sektor: string;
  alamat_lengkap: string;
  kabupaten_kota: string;
  provinsi: string;
  nomor_kontak: string | null;
  email: string | null;
  latitude: number | null;
  longitude: number | null;
  status_kurasi_bi: string;
  data_quality_score: number;
  updated_at: string;
  source_primary: string;
  mongo_raw_id?: string | null;
}

export interface UmkmEnrichmentLog {
  id_log: string;
  id_umkm: string;
  nama_usaha: string;
  field_diperkaya: string;
  nilai_lama: string;
  nilai_baru: string;
  sumber_pengaya: string;
  metode_matching: string;
  confidence_score: number;
  action_status: LogStatus;
  timestamp_enrichment: string;
}

export interface RawUmkmDocument {
  _id?: string;
  id?: string;
  source_id: string;
  source_name: string;
  source_url: string;
  batch_id: string;
  extracted_at: string;
  raw_payload: Record<string, unknown>;
}

export interface UmkmDetailResponse {
  record: UmkmCleanRecord;
  enrichment_history: UmkmEnrichmentLog[];
  raw_provenance: RawUmkmDocument | null;
}

export interface UmkmListResponse {
  items: UmkmCleanRecord[];
  total: number;
  limit: number;
  offset: number;
}

export interface EtlAuditLog {
  run_id: string;
  batch_id: string;
  source_name: string;
  rows_in: number;
  rows_enriched: number;
  rows_merged: number;
  rows_rejected: number;
  avg_dq_score: number;
  latency_ms: number;
  throughput_rps: number;
  created_at: string;
}

export interface RejectedRecord {
  reject_id: string;
  run_id: string;
  source_id: string;
  nama_usaha: string;
  raw_reason: string;
  failed_rule: string;
  created_at: string;
}

export interface EtlStatusResponse {
  scheduler_enabled: boolean;
  is_executing: boolean;
  interval_seconds: number;
  next_run_at: string | null;
  total_batches_executed: number;
  kafka_mode: "kafka_kraft" | "in_memory_bus";
  kafka_topic_raw: string;
  events_published: number;
  events_consumed: number;
  last_audit: EtlAuditLog | null;
  stage_states: Array<{ stage: string; status: string }>;
}

export interface AuditRunsResponse {
  runs: EtlAuditLog[];
  rejected_records: RejectedRecord[];
}

export interface ModuleOwnershipItem {
  member_name: string;
  nim: string;
  role: string;
  module_path: string;
  status: "completed" | "interface_ready";
  summary: string;
}

export interface ArchitectureSummary {
  storage_mode: StorageMode;
  postgres_tables: Array<{
    name: string;
    pk: string;
    fk?: string;
    indexes: string[];
    columns: string[];
    purpose: string;
  }>;
  mongo_collections: Array<{
    name: string;
    indexes: string[];
    sample_fields: string[];
    purpose: string;
  }>;
  team_modules: ModuleOwnershipItem[];
}

export interface ReconciliationReport {
  reconcile_id: string;
  run_timestamp: string;
  mode: string;
  consistency_status: "CONSISTENT" | "DISCREPANCY_FOUND";
  passed: boolean;
  counts: {
    mongo_raw_total: number;
    mongo_unique_source_ids: number;
    pg_clean_total: number;
    pg_merged_total: number;
    pg_rejected_total: number;
    accounted_total: number;
    unaccounted_delta: number;
    orphan_in_mongo: number;
    orphan_in_postgres: number;
    batch_mismatch_count: number;
  };
  batch_reconciliation: Array<{
    batch_id: string;
    mongo_raw_count: number;
    mongo_metadata_fetched: number;
    pg_audit_rows_in: number;
    delta: number;
    consistent: boolean;
  }>;
  source_breakdown_mongo: Record<string, number>;
}
