# Credit Pool Document Enricher

> **Status:** Archived internal utility (portfolio showcase) · **Engine:** Polars + Calamine · **Matching:** RapidFuzz · **Author:** Andrii Didenko

A Python ETL utility for indexing, deduplicating, and enriching credit-pool document registries prior to CRM/document-management migration.

## Case Study (STAR)
- **Situation:** During legacy-to-new CRM migration, incoming pool manifests arrived as `.xlsx` sheets with inconsistent column names, raw document titles, duplicate entries, and no consolidated entity metadata, while master reference data lived across multiple Excel exports.
- **Task:** Automate column resolution, normalize document types, compute file integrity hashes, join pool records against the reference base on a composite key (`INN_CONTRACT`), and export two ready-to-import workbooks.
- **Action:** Built `Fuzz.py` using `Polars` (`calamine` reader for fast Excel ingestion), `RapidFuzz` with persistent JSON caching (`column_mappings.json`), `ThreadPoolExecutor` for parallel SHA256/size inspection, and a single-pass in-memory `left join` to produce both a physical file registry (`Файл_1_*.xlsx`) and a deduplicated document registry (`Файл_2_*.xlsx`).
- **Result:** Replaced manual VLOOKUP/Excel reconciliation across multi-file pools with a repeatable batch pipeline, while preserving exact key-matching behavior on anonymized fixtures.

## Key Features
- **Column Resolution & Memory (`column_mappings.json`):** Exact match, `RapidFuzz` suggestions (`>= 75%`), interactive CLI fallback, and persistent mapping cache.
- **Document Type Normalization:** Fuzzy matching (`>= 80%`) against `DOCUMENT_TYPES_MAP` (`credit_agreement`, `payment_document`, `factoring_document`, `other_credit_document`).
- **Parallel File Profiling:** Multi-threaded `SHA256` (`sd:<hash>`) and byte-size extraction with 1 MB chunked reads.
- **Single-Load Base Enrichment:** Loads `Base64/*.xlsx` once, normalizes `UPPER(TRIM(rnokpp_edrpou)) + "_" + UPPER(TRIM(contract_number))`, and enriches pool records via `left join`.
- **Dual Output:** Generates `Файл_1_<pool>.xlsx` (storage/dedup registry) and `Файл_2_<pool>.xlsx` (enriched, deduplicated document registry).

## Sample Data & Verification Notes
- The `samples/` directory contains **synthetic/anonymized fixtures** (`Company_1_anonymized.xlsx` and `Pull_request_anonymized.xlsx`) plus sample outputs so key-join and deduplication logic can be inspected without exposing real counterparties.
- **Empty `Розмір, байт` and `SHA256` in sample `Файл_1`:** Expected when running against `Pull_request_anonymized.xlsx`, because its `File Path` entries use non-existent placeholder network paths (`\\mock-share\...`). The pipeline intentionally does not fabricate hashes for missing files.

## Quick Start
```bash
pip install -r requirements.txt
python Fuzz.py
