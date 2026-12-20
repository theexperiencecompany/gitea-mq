-- +goose Up
-- A batch may be built on top of an earlier live batch's tested tip
-- (GITEA_MQ_BATCH_PARALLEL) instead of the target branch.
ALTER TABLE batches
    ADD COLUMN base_batch_id BIGINT REFERENCES batches(id) ON DELETE SET NULL,
    ADD COLUMN base_sha TEXT;

-- At most one live batch on the target itself and at most one on top of any
-- batch, so with GITEA_MQ_BATCH_PARALLEL=1 a branch keeps one live batch.
DROP INDEX ux_batches_live;
CREATE UNIQUE INDEX ux_batches_live ON batches(repo_id, target_branch, COALESCE(base_batch_id, 0))
    WHERE state IN ('forming', 'testing');

-- +goose Down
DROP INDEX ux_batches_live;
CREATE UNIQUE INDEX ux_batches_live ON batches(repo_id, target_branch)
    WHERE state IN ('forming', 'testing');
ALTER TABLE batches DROP COLUMN base_sha, DROP COLUMN base_batch_id;
