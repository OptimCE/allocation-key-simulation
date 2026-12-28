-- Migration 004: a result says how it was computed.
--
-- The CWaPE's list of standard keys (CD-23d27-CWaPE-0928, section 4.2) shares the
-- second and third iterations pro rata to what each participant still has to
-- cover. The simulation used their whole consumption instead, lost the energy
-- that no share covered, and gave the sharing rate of the first iteration's part
-- of the injection. All three are corrected.
--
-- Existing results are left as they are: NULL says they come from the former
-- calculation, and the web app says so where a new run would give other figures.
--
-- Run it before deploying the images that use the column. The current ones
-- ignore it.

BEGIN;

ALTER TABLE simulation
    ADD COLUMN IF NOT EXISTS calculation_method VARCHAR(32) NULL;

INSERT INTO schema_version (version, description)
VALUES (4, 'Calculation method of a simulation')
ON CONFLICT DO NOTHING;

COMMIT;
