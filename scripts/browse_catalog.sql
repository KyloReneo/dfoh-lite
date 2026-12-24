-- VS Code: open this file as SQL, not the .duckdb file preview.
-- Requires the compatibility catalog already attached AS dfoh_viewer READ_ONLY.
-- Execute the next three statements first (select them, then Ctrl+Enter).
-- Repeat after the extension connection resets. No catalog/data writes occur.

SET VARIABLE dfoh_data_root = (
    SELECT regexp_replace(replace(path, chr(92), '/'), '/[^/]+$', '')
    FROM duckdb_databases()
    WHERE database_name = 'dfoh_viewer'
);

SET file_search_path = getvariable('dfoh_data_root');

USE dfoh_viewer;

-- Inventory contains one row per dataset (currently 26), not all observations.
SELECT dataset_name, row_count, publication_status
FROM dfoh_viewer.main.dataset_inventory
ORDER BY dataset_name;

-- Counts verify the data views can locate their relative Parquet files.
SELECT count(*) AS rib_edges FROM dfoh_viewer.main.rib_edges;
SELECT count(*) AS rib_paths FROM dfoh_viewer.main.rib_paths;
SELECT count(*) AS candidates FROM dfoh_viewer.main.dfoh_new_edges_30m;

-- Run one selected statement at a time to keep preview materialization small.
SELECT * FROM dfoh_viewer.main.rib_edges
ORDER BY observation_count DESC LIMIT 100;

SELECT * FROM dfoh_viewer.main.dfoh_new_edges_30m LIMIT 100;

SELECT * FROM dfoh_viewer.main.dfoh_new_edge_evidence_30m LIMIT 100;

SELECT * FROM dfoh_viewer.main.dfoh_new_edges_30m_peeringdb LIMIT 100;