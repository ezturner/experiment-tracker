-- Runs whose newest segments are not counted yet. The counts are taken after the commit that adds the
-- segments, so they can fail on their own.
ALTER TABLE trk_heads ADD COLUMN IF NOT EXISTS recount BOOLEAN NOT NULL DEFAULT false;
