-- Migration 003: an uploaded file may come with a column mapping, and a file the
-- worker cannot use gives a coded error.
--
-- Until now the file's headers had to be the participants' names, and
-- injection_name named its one production column. column_mapping says instead
-- which column is what, so that a DSO's file can be used as it is:
--   {"consumers": {"<name in the key>": "<column>"}, "injection": ["<column>"]}
-- Its injection columns replace injection_name, which is then NULL. The FILE
-- branch of ck_simulation_source requires one of the two.
--
-- error_code (FILE_EMPTY, FILE_CONSUMER_COLUMNS_MISSING, ...) and error_params
-- sit beside error_message, whose free text the web app could not translate.
--
-- Run it before deploying the images that use the columns. The current ones
-- ignore them.

BEGIN;

ALTER TABLE simulation
    ADD COLUMN IF NOT EXISTS column_mapping JSONB       NULL,
    ADD COLUMN IF NOT EXISTS error_code     VARCHAR(64) NULL,
    ADD COLUMN IF NOT EXISTS error_params   JSONB       NULL;

ALTER TABLE simulation DROP CONSTRAINT IF EXISTS ck_simulation_source;
ALTER TABLE simulation ADD CONSTRAINT ck_simulation_source CHECK (
    (source = 1
        AND file_storage_key IS NOT NULL
        AND file_name        IS NOT NULL
        AND (injection_name IS NOT NULL OR column_mapping IS NOT NULL))
 OR (source = 2
        AND id_sharing_operation IS NOT NULL
        AND period_start         IS NOT NULL
        AND period_end           IS NOT NULL
        AND period_start <= period_end)
);

INSERT INTO schema_version (version, description)
VALUES (3, 'Column mapping of an uploaded file, coded file errors')
ON CONFLICT DO NOTHING;

COMMIT;
