ALTER TABLE dart_matches
    ADD COLUMN IF NOT EXISTS set_count SMALLINT;

ALTER TABLE dart_matches
    ADD COLUMN IF NOT EXISTS legs_per_set SMALLINT;

UPDATE dart_matches
SET set_count=COALESCE(set_count, 1),
    legs_per_set=COALESCE(legs_per_set, 5)
WHERE set_count IS NULL OR legs_per_set IS NULL;

ALTER TABLE dart_matches
    ALTER COLUMN set_count SET NOT NULL,
    ALTER COLUMN legs_per_set SET NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname='dart_matches_set_count_positive'
    ) THEN
        ALTER TABLE dart_matches
            ADD CONSTRAINT dart_matches_set_count_positive CHECK (set_count > 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname='dart_matches_legs_per_set_positive'
    ) THEN
        ALTER TABLE dart_matches
            ADD CONSTRAINT dart_matches_legs_per_set_positive CHECK (legs_per_set > 0);
    END IF;
END $$;
