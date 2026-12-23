-- +goose Up
-- The stack merge the forge was asked to run in the background for this batch:
-- NULL none, '' asked but its id is not known yet, else the forge's id for it.
-- It outlives a restart, so the target stays this batch's until the merge ends.
ALTER TABLE batches ADD COLUMN stack_merge TEXT;

-- +goose Down
ALTER TABLE batches DROP COLUMN stack_merge;
