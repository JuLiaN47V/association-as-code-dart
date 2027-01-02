ALTER TABLE dartboard
    ADD COLUMN IF NOT EXISTS board_number INTEGER;

UPDATE dartboard
SET board_number = dartboard_id
WHERE board_number IS NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'dartboard_board_number_unique'
    ) THEN
        ALTER TABLE dartboard
            ADD CONSTRAINT dartboard_board_number_unique UNIQUE(board_number);
    END IF;
END $$;

ALTER TABLE dartboard
    ALTER COLUMN board_number SET NOT NULL;
ALTER TABLE dart_scores
    ADD COLUMN IF NOT EXISTS darts_used SMALLINT;

UPDATE dart_scores
SET darts_used = 3
WHERE darts_used IS NULL;

ALTER TABLE dart_scores
    ALTER COLUMN darts_used SET NOT NULL;
