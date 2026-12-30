-- Remove the database objects owned by the COSS API extension.
-- Run with psql against a quiescent Master Data 1.2.0 database.  This is
-- intentionally safe to run more than once and does not alter catalogue data.
BEGIN;

DROP TRIGGER IF EXISTS trg_g2p_coss_geo_level_value_attributes ON g2p_geo_level_values;
DROP TRIGGER IF EXISTS trg_g2p_auto_generate_mds_id ON g2p_list_version_values;
DROP TRIGGER IF EXISTS trg_g2p_coss_catalog_certification ON g2p_list_version_values;

DROP FUNCTION IF EXISTS g2p_coss_geo_level_value_attributes();
DROP FUNCTION IF EXISTS g2p_auto_generate_mds_id();
DROP FUNCTION IF EXISTS g2p_coss_catalog_certification();
DROP FUNCTION IF EXISTS g2p_mds_prefix_for_list(text);

DROP TABLE IF EXISTS g2p_list_code_counters;

ALTER TABLE IF EXISTS g2p_attributes
    DROP COLUMN IF EXISTS table_type;
ALTER TABLE IF EXISTS g2p_geo_version_units
    DROP COLUMN IF EXISTS attributes;
ALTER TABLE IF EXISTS g2p_geo_level_values
    DROP COLUMN IF EXISTS attributes;

COMMIT;
