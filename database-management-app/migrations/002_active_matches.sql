ALTER TABLE dart_matches
    ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE;

ALTER TABLE dart_matches
    ADD COLUMN IF NOT EXISTS current_participant_id INTEGER;

ALTER TABLE dart_set
    ADD COLUMN IF NOT EXISTS winner_participant_id INTEGER;

ALTER TABLE dart_leg
    ADD COLUMN IF NOT EXISTS winner_participant_id INTEGER;
