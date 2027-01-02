-- The names that the logging adapter was given, where different ones may lead to one slug.
ALTER TABLE trk_projects ADD COLUMN IF NOT EXISTS external_name TEXT;
ALTER TABLE trk_runs ADD COLUMN IF NOT EXISTS external_name TEXT;
