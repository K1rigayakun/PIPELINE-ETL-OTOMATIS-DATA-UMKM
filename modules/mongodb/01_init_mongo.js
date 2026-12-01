// MongoDB 7 initialization script executed automatically via /docker-entrypoint-initdb.d
// Database: umkm_datalake
// Penanggung Jawab: Tegar Madya Shafwan (241712002)

const targetDb = db.getSiblingDB("umkm_datalake");

function ensureCollection(name, validator) {
  const existing = targetDb.getCollectionNames();
  if (!existing.includes(name)) {
    targetDb.createCollection(name, {
      validator: validator,
      validationLevel: "strict",
      validationAction: "error"
    });
  } else {
    targetDb.runCommand({
      collMod: name,
      validator: validator,
      validationLevel: "strict",
      validationAction: "error"
    });
  }
}

ensureCollection("raw_umkm_documents", {
  $jsonSchema: {
    bsonType: "object",
    required: ["_id", "source_id", "source_name", "source_url", "batch_id", "extracted_at", "raw_payload"],
    additionalProperties: true,
    properties: {
      _id: { bsonType: "string", minLength: 1, maxLength: 128 },
      entity_key: { bsonType: "string", minLength: 3, maxLength: 128 },
      source_id: { bsonType: "string", minLength: 1 },
      source_name: { bsonType: "string", minLength: 1 },
      source_url: { bsonType: "string", minLength: 1 },
      source_format: { bsonType: "string" },
      extracted_at: { bsonType: "date" },
      ingested_at: { bsonType: "date" },
      batch_id: { bsonType: "string", minLength: 1 },
      payload_hash: { bsonType: "string", pattern: "^[a-f0-9]{64}$" },
      schema_version: { bsonType: "string", pattern: "^[0-9]+\\.[0-9]+\\.[0-9]+$" },
      data_origin: { bsonType: "string", enum: ["synthetic", "live", "public_portal", "kki_bi", "satu_data", "nominatim"] },
      source_reliability: {
        bsonType: "string",
        enum: ["pl_kumkm_verified", "sidt_data_masuk", "kki_curated_catalog", "unverified_manual"]
      },
      ingest_status: { bsonType: "string", enum: ["valid", "partial"] },
      raw_payload: { bsonType: "object", additionalProperties: true }
    }
  }
});

ensureCollection("source_metadata_logs", {
  $jsonSchema: {
    bsonType: "object",
    required: ["batch_id", "source_name", "source_url", "status"],
    additionalProperties: true,
    properties: {
      batch_id: { bsonType: "string", minLength: 1 },
      source_name: { bsonType: "string", minLength: 1 },
      source_url: { bsonType: "string", minLength: 1 },
      fetched_count: { bsonType: ["int", "long"], minimum: 0 },
      status: {
        bsonType: "string",
        enum: ["SUCCESS", "PARTIAL", "FAILED", "running", "success", "partial_success", "failed"]
      },
      logged_at: { bsonType: "date" },
      started_at: { bsonType: "date" },
      finished_at: { bsonType: ["date", "null"] }
    }
  }
});

ensureCollection("raw_umkm_quarantine", {
  $jsonSchema: {
    bsonType: "object",
    required: ["_id", "batch_id", "source_name", "quarantined_at", "error_type", "error_message", "data_origin", "raw_record"],
    additionalProperties: false,
    properties: {
      _id: { bsonType: "string", minLength: 1 },
      batch_id: { bsonType: "string", minLength: 1 },
      source_name: { bsonType: "string" },
      source_id: { bsonType: ["string", "null"] },
      quarantined_at: { bsonType: "date" },
      error_type: { bsonType: "string", minLength: 1 },
      error_message: { bsonType: "string", minLength: 1 },
      data_origin: { bsonType: "string", enum: ["synthetic"] },
      raw_record: {}
    }
  }
});

// Indexes for raw_umkm_documents
targetDb.raw_umkm_documents.createIndex(
  { entity_key: 1, payload_hash: 1 },
  {
    name: "uniq_entity_payload",
    unique: true,
    partialFilterExpression: { entity_key: { $exists: true }, payload_hash: { $exists: true } }
  }
);
targetDb.raw_umkm_documents.createIndex(
  { source_name: 1, source_id: 1, extracted_at: -1 },
  { name: "idx_source_id_extracted" }
);
targetDb.raw_umkm_documents.createIndex(
  { entity_key: 1, extracted_at: -1, ingested_at: -1, _id: -1 },
  { name: "idx_entity_latest_sort" }
);
targetDb.raw_umkm_documents.createIndex({ extracted_at: -1 }, { name: "idx_extracted_at" });
targetDb.raw_umkm_documents.createIndex({ batch_id: 1 }, { name: "idx_batch_id" });
targetDb.raw_umkm_documents.createIndex({ source_reliability: 1 }, { name: "idx_source_reliability" });
targetDb.raw_umkm_documents.createIndex(
  { "raw_payload.nama_usaha": "text", "raw_payload.nama_brand": "text" },
  { name: "txt_raw_payload_nama_usaha" }
);

// Indexes for source_metadata_logs
targetDb.source_metadata_logs.createIndex(
  { batch_id: 1, source_name: 1 },
  { name: "uniq_batch_source", unique: true }
);
targetDb.source_metadata_logs.createIndex(
  { source_name: 1, started_at: -1 },
  { name: "idx_source_started" }
);

// Indexes for raw_umkm_quarantine
targetDb.raw_umkm_quarantine.createIndex({ batch_id: 1 }, { name: "idx_quarantine_batch" });
targetDb.raw_umkm_quarantine.createIndex({ quarantined_at: -1 }, { name: "idx_quarantine_time" });

// Read-only view resolving latest snapshot per entity_key without mutating immutable raw docs
if (targetDb.getCollectionNames().includes("vw_raw_umkm_latest")) {
  targetDb.vw_raw_umkm_latest.drop();
}
targetDb.createView("vw_raw_umkm_latest", "raw_umkm_documents", [
  { $match: { entity_key: { $exists: true } } },
  { $sort: { entity_key: 1, extracted_at: -1, ingested_at: -1, _id: -1 } },
  { $group: { _id: "$entity_key", latest_doc: { $first: "$$ROOT" } } },
  { $replaceRoot: { newRoot: "$latest_doc" } }
]);
