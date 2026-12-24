-- +goose Up
-- While a failed batch's PRs are each tested alone (GITEA_MQ_BLAME_WORKFLOW):
-- the check that failed, the runs started for it and their results so far.
ALTER TABLE batches ADD COLUMN blame JSONB;

-- +goose Down
ALTER TABLE batches DROP COLUMN blame;
