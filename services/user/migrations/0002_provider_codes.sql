-- +goose Up
-- Empty while only the SMS provider knows the code. Filled once it was right.
ALTER TABLE otp_challenges ALTER COLUMN code_hash DROP NOT NULL;

-- +goose Down
DELETE FROM otp_challenges WHERE code_hash IS NULL;
ALTER TABLE otp_challenges ALTER COLUMN code_hash SET NOT NULL;
