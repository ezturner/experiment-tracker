-- Runs the seeder made and nobody has changed since. Only these are replaced by the next seeding; runs
-- from before this column are treated as somebody's own.
ALTER TABLE trk_runs ADD COLUMN IF NOT EXISTS sample BOOLEAN NOT NULL DEFAULT FALSE;
-- Whether the cluster's marker is in its bucket. A bucket without one is then the wrong bucket.
ALTER TABLE trk_instance ADD COLUMN IF NOT EXISTS bound BOOLEAN NOT NULL DEFAULT FALSE;
