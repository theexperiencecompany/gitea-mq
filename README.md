# gitea-mq

Status: stable

A merge queue for [Gitea](https://gitea.com) and GitHub. Serializes PR merges
so your main branch stays green.

## This fork (theexperiencecompany)

`main` here is upstream `main` plus, one commit each (each offered upstream
as its own PR): late join (`GITEA_MQ_BATCH_JOIN_WINDOW`), verified landings
and the stack pre-check, reading GitHub's async merge result with the
fast-forward fallback for a failed stack merge, the shared git cache, and
linear batch history (`GITEA_MQ_BATCH_LINEAR`). Every push to `main` builds
the multi-arch image `ghcr.io/theexperiencecompany/gitea-mq:<full commit sha>`
(also `:main` and `:sha-<short>`) with `.github/workflows/docker-image.yml`.

### Deploy (GAIA's queue on `rex-oracle`, `/opt/gitea-mq`)

1. Once, before turning linear history on: give the `gaia-merge-queue` GitHub
   App **Repository permissions → Workflows: Read and write** and accept the
   new permission on the installation. Without it GitHub refuses the batch push
   of any PR that touches `.github/workflows/` (that PR is then ejected with
   `push_rejected`; the rest still land).
2. In `.env` set `GITEA_MQ_BATCH_LAND=squash-each` (PRs land through GitHub's
   squash merge and show as merged; the batch is tested on the linear build)
   or `GITEA_MQ_BATCH_LINEAR=true` (fast-forward of the linear build), and keep
   `GITEA_MQ_BATCH_JOIN_WINDOW=3m`, `GITEA_MQ_EJECT_HINT` set to ``Reproduce: `mise ci:status {pr}` `` (and `GITEA_MQ_BATCH_MAX=5`,
   `GITEA_MQ_SKIP_QUEUE_IF_UP_TO_DATE=false`).
3. In `docker-compose.yml` set
   `image: ghcr.io/theexperiencecompany/gitea-mq:<sha>` (the package must be
   public, or `docker login ghcr.io` with a token that has `read:packages`).
4. `sudo docker compose pull gitea-mq && sudo docker compose up -d gitea-mq`,
   then check the startup line shows `batch_linear=true` and watch the first
   batch: one push of `gitea-mq/batch/<n>`, one CI run, master gains one
   commit per PR.

No database migration is involved; state stays in Postgres.

### Rollback

- Landing mode only: unset `GITEA_MQ_BATCH_LAND` (back to `fast-forward`) and
  `sudo docker compose up -d gitea-mq`.
- Linear history only: set `GITEA_MQ_BATCH_LINEAR=false` and
  `sudo docker compose up -d gitea-mq`.
- Whole image: set `image:` back to the previous tag
  (`ghcr.io/theexperiencecompany/gitea-mq:join-window-b0c639f7`, loaded on the
  VM) and `sudo docker compose up -d gitea-mq`. A batch in flight is resumed
  from Postgres by either version.

Alert on `increase(gitea_mq_prs_dequeued_total{reason=~"not_landed|push_rejected"}[1h]) > 0`
and on `increase(gitea_mq_batch_build_errors_total[30m]) > 3`.

## Workflow

There are no bot commands. gitea-mq registers itself as a required status check
and hooks into the existing "Merge when checks succeed" / auto-merge button.

When someone clicks that button, gitea-mq notices the pending automerge and
enqueues the PR. For the PR at the head of the queue it creates a temporary
branch (`gitea-mq/<pr>`) that merges the PR into the current target branch, and
CI runs there. If all required checks pass, gitea-mq marks its own status
`success` and the forge's automerge completes the merge. If a check fails or
times out, gitea-mq withdraws the merge intent (cancels automerge, removes
the merge label) and posts a comment saying what went wrong.

Alternatively, adding the merge label (default `merge-queue`, see
`GITEA_MQ_MERGE_LABEL`) to a PR enqueues it without automerge. On GitHub this
is the way to merge [stacked pull requests](https://gh.io/stacks), which have
no auto-merge: label the topmost PR you want to merge, gitea-mq tests the
whole stack against the stack's base branch and, on green, marks all stack
heads as passed and performs the atomic stack merge itself. The PR is only
enqueued once every member's own CI is green, since the forge re-checks each
member while merging. Stacked PRs
without the label get a pending `gitea-mq` status hinting at this workflow.
Removing the label removes the PR from the queue. The label only counts when
added by a user with write access. Otherwise gitea-mq removes it and comments.

By default one PR is tested at a time per target branch (see Batching below
for testing several at once). PRs targeting different
branches get independent queues. If the head-of-queue PR already contains the
current target tip, the merge-branch run is skipped and the PR's own green CI
is accepted, since the merged tree would be identical (disable with
`GITEA_MQ_SKIP_QUEUE_IF_UP_TO_DATE=false` if your `gitea-mq/*` CI runs a
larger suite than PR CI).

## Requirements

- Gitea >= 1.22 and/or a GitHub App. With Gitea >= 1.24 (or a Forgejo release
  based on it) CI results arrive via the commit-status webhook and idle repos
  are only reconciled every `GITEA_MQ_IDLE_POLL_INTERVAL`; older versions fall
  back to polling every `GITEA_MQ_POLL_INTERVAL`.
- PostgreSQL
- For Gitea/Forgejo: an API token with `repository` and `issue` read/write scopes
  (the PR timeline and comments are served via the issue API)

## Configuration

gitea-mq can manage Gitea repos, GitHub repos, or both from one process. At
least one backend must be configured. All configuration is via environment
variables.

Variables marked `/ _FILE` can instead be read from the file named by
`<VAR>_FILE`, keeping secrets out of the process environment.

| Variable | Required | Default | Description |
|---|---|---|---|
| `GITEA_MQ_GITEA_URL` | gitea | - | Gitea instance URL. Setting this enables the Gitea backend. |
| `GITEA_MQ_GITEA_TOKEN` / `_FILE` | gitea | - | API token with `repository` and `issue` read/write scopes |
| `GITEA_MQ_REPOS` | no | - | Comma-separated `owner/repo` list of Gitea repos (optional when `GITEA_MQ_TOPIC` is set) |
| `GITEA_MQ_TOPIC` | no | - | Discover Gitea repos by topic instead of (or in addition to) a static list |
| `GITEA_MQ_WEBHOOK_SECRET` / `_FILE` | gitea | - | Shared secret for the Gitea webhook HMAC |
| `GITEA_MQ_GITHUB_APP_ID` | github | - | GitHub App ID. Setting this enables the GitHub backend. |
| `GITEA_MQ_GITHUB_PRIVATE_KEY` / `_FILE` | github | - | PEM-encoded App private key, or path to a file containing it |
| `GITEA_MQ_GITHUB_WEBHOOK_SECRET` / `_FILE` | github | - | Webhook secret configured on the GitHub App |
| `GITEA_MQ_GITHUB_REPOS` | no | - | Comma-separated `owner/repo` list of GitHub repos to manage in addition to all repos the App is installed on |
| `GITEA_MQ_GITHUB_POLL_INTERVAL` | no | `GITEA_MQ_POLL_INTERVAL` | Override the reconcile poll interval for GitHub (its rate limit is much higher) |
| `GITEA_MQ_DATABASE_URL` / `_FILE` | yes | - | PostgreSQL connection string |
| `GITEA_MQ_LISTEN_ADDR` | no | `:8080` | HTTP listen address |
| `GITEA_MQ_WEBHOOK_PATH` | no | `/webhook` | Legacy alias for the Gitea webhook endpoint (the canonical path is `/webhook/gitea`) |
| `GITEA_MQ_EXTERNAL_URL` | yes | - | URL where Gitea can reach this service (used for webhook auto-setup and commit status target URLs) |
| `GITEA_MQ_POLL_INTERVAL` | no | `30s` | Reconcile poll interval for repos with active queue work |
| `GITEA_MQ_IDLE_POLL_INTERVAL` | no | `15m` | Reconcile poll interval for idle repos (no active queue entries). Only used on forges that deliver CI status via webhooks (GitHub, Gitea >= 1.24); there idle repos are driven by webhooks and this periodic poll is just a safety net for deliveries missed while the service was down. Keeping it long bounds forge API usage to the number of repos with live queues rather than all managed repos |
| `GITEA_MQ_CHECK_TIMEOUT` | no | `1h` | Timeout for required checks |
| `GITEA_MQ_SKIP_QUEUE_IF_UP_TO_DATE` | no | `true` | Skip the merge-branch CI run when a PR is already rebased onto the target branch tip (its own green CI already covers the merged tree) |
| `GITEA_MQ_REQUIRED_CHECKS` | no | - | Fallback required CI contexts when branch protection has none (comma-separated) |
| `GITEA_MQ_MERGE_LABEL` | no | `merge-queue` | Label that enqueues a PR (stack-aware on GitHub); set to `none` to disable |
| `GITEA_MQ_PRIORITY_LABEL` | no | - | PRs carrying this label are tested ahead of unlabelled ones, without interrupting running tests |
| `GITEA_MQ_LABEL_PREFIX` | no | `mq/` | Prefix of the queue state labels set on PRs (see [Queue labels](#queue-labels)); set to `none` to disable |
| `GITEA_MQ_BATCH_MAX` | no | `1` | Max PRs tested together as one batch. `1` = batching off (legacy behaviour). `0` = everything currently queued |
| `GITEA_MQ_BATCH_PARALLEL` | no | `1` | How many batches of a branch test at once; each one after the first is built on the tested tip of the one before. Needs `GITEA_MQ_BATCH_MAX` ≠ 1. See [Parallel batches](#parallel-batches) |
| `GITEA_MQ_FAIL_FAST` | no | `false` | Fail a testing batch on its first failed GitHub Actions job instead of waiting for the required checks. See [Fail fast](#fail-fast) |
| `GITEA_MQ_BLAME_WORKFLOW` | no | (empty) | Workflow file (e.g. `ci.yml`) that repeats a failed batch's failed checks on each PR alone, to eject the culprit without bisecting. See [Finding the culprit](#finding-the-culprit) |
| `GITEA_MQ_FAIL_FAST_IGNORE` | no | (empty) | Comma-separated check-run names that never trip `GITEA_MQ_FAIL_FAST` |
| `GITEA_MQ_EJECT_HINT` | no | (empty) | A line added to every failed-check ejection comment; `{pr}` becomes the PR number, e.g. ``Reproduce: `mise ci:status {pr}` `` |
| `GITEA_MQ_REQUEUE_ON_PUSH` | no | `false` | A queued PR that gets new commits keeps its merge label and auto-merge: it leaves its batch (which is rebuilt without it) and re-enters the queue at the new head once that head's checks pass. Off: the merge intent is withdrawn, as before |
| `GITEA_MQ_BATCH_LAND` | no | `fast-forward` | How a green batch lands: `fast-forward` the target to the tested commit, or `squash-each` (merge each PR through the forge's squash merge so it shows as merged). Needs `GITEA_MQ_BATCH_MAX` ≠ 1. See [Squash-each landing](#squash-each-landing) |
| `GITEA_MQ_BATCH_LINEAR` | no | `false` | Build each batch as one commit per PR on the target tip instead of merge commits, pushed once; the target gets linear history. Needs `GITEA_MQ_BATCH_MAX` ≠ 1. See [Linear history](#linear-history) |
| `GITEA_MQ_BATCH_JOIN_WINDOW` | no | `0` | A Go duration (e.g. `2m`). PRs queued while the current batch has been building for less than this join it: the batch branch is rebuilt with them and CI restarts. `0` = off, later PRs wait for the next batch. Needs `GITEA_MQ_BATCH_MAX` ≠ 1 |
| `GITEA_MQ_BISECT_MAX_STEPS` | no | `0` | Cap on CI builds spent bisecting one batch. `0` = unlimited |
| `GITEA_MQ_REFRESH_INTERVAL` | no | `10s` | Dashboard auto-refresh interval |
| `GITEA_MQ_DISCOVERY_INTERVAL` | no | `5m` | How often to re-scan Gitea topics and GitHub installations |
| `GITEA_MQ_CACHE_DIR` | no | `$XDG_CACHE_HOME/gitea-mq` | Directory for persistent bare git clones used for merge operations; unused repos are removed after 30 days |
| `GITEA_MQ_LOG_LEVEL` | no | `info` | Log level: debug, info, warn, error |

## Batching (bors-style)

With `GITEA_MQ_BATCH_MAX` ≠ 1, gitea-mq tests up to N queued PRs at once on a
single `gitea-mq/batch/<id>` branch. On green it **fast-forwards the target
branch itself** to the tested SHA (the merged tree is exactly what CI saw). On
red it bisects: split, retest the first half from the current target tip, land
passing halves immediately, eject the failing singleton, then continue with the
pending halves.

With `GITEA_MQ_BATCH_JOIN_WINDOW` set, a PR enqueued while the live batch is
younger than the window joins it instead of waiting: the batch branch is
rebuilt with the newcomer and its CI restarts. Joining stops once the batch
holds `BATCH_MAX` PRs, never involves a stack top (on either side), and never
happens once the batch has started bisecting or landing, or has lost a member:
an ejected PR's place stays empty, so the PRs that passed land on the next build. Each join restarts the
window, so keep it short relative to your CI time.

### PRs stacked while queued

GitHub refuses the plain merge of a PR that is in a stack. In
`GITEA_MQ_BATCH_LAND=squash-each` mode, stacks are looked up again just before a
batch lands. A PR that was put in a stack meanwhile lands through the stack
merge, with the rest of its batch and without a new build. If it now sits on a
PR that its tested head does not contain, landing it would land that one
untested, so it is ejected with a comment and the others are tested again.

### Linear history

With `GITEA_MQ_BATCH_LINEAR=true`, gitea-mq builds the batch branch in its own
git cache instead of through the forge's merge API: each PR, in queue order,
is replayed onto the target tip as one commit whose only parent is the
previous one (the three-way merge of the tip and the PR head, like a squash
merge). A PR of one commit keeps its author, date and message; a longer PR is
squashed under `<title> (#<n>)` with its commit subjects. The branch is pushed
once, at the final SHA, so CI starts one run per build and the target never
gets "Merge ... into gitea-mq/batch/N" commits. On green the target is
fast-forwarded to exactly that tested SHA, as before.

- A PR that conflicts with the tip or with an earlier PR in the batch is
  removed with a comment; the others are built without it. Bisection rebuilds
  each half the same way.
- If the forge refuses the push (for a GitHub App this is typically a commit
  touching `.github/workflows/` without the App's **Workflows: read and
  write** permission), the batch is bisected until the PR it refuses is alone,
  which is removed with the forge's message (`push_rejected`); the rest land.
- The replayed commits are new, so the forge never sees the PR head on the
  target: every landed PR is closed with a "Merged as `<sha>`" comment and
  shows as closed, not merged.
- Stacks keep the merge build and land through GitHub's stack merge.
- `GITEA_MQ_SKIP_QUEUE_IF_UP_TO_DATE` does not apply: the batch commit is
  always rebuilt.
- GitHub needs no extra setup beyond the permission above: git runs over
  HTTPS with the App's installation token, in `GITEA_MQ_CACHE_DIR`.

### Squash-each landing

With `GITEA_MQ_BATCH_LAND=squash-each` (GitHub), a batch is tested on a
linear build as above, and when it is green each PR is merged in queue order
with GitHub's own squash merge (`PUT /pulls/{n}/merge`, `merge_method=squash`,
pinned to the tested head), so every PR gets GitHub's Merged badge and the
target one squash commit per PR. Afterwards the target's tree must equal the
tested batch commit's tree.

- Each merged PR is recorded at once, and a PR the forge already reports as
  merged is never merged again, so a retry after a crash or a transient error
  never lands one twice; the rest is then retested on the new target.
- A refused merge stops the landing: that PR is removed with GitHub's message
  quoted (`merge_refused`, or `missing_permission` for a PR that changes
  `.github/workflows/` while the App lacks **Workflows: Read and write**), and
  the PRs after it are retested on top of what landed.
- If the final tree differs (something else changed the target meanwhile),
  every PR in the batch gets a comment and
  `gitea_mq_land_tree_mismatches_total` counts it.
- A stack is tested on the same replay, one commit per member (each from
  the member below's head), and lands through GitHub's asynchronous stack
  merge with squash (`PUT /pulls/{top}/merge-async`, as `gh stack merge`
  does; the classic merge endpoint refuses stacked PRs), pinned to the
  tested top head. GitHub lands one squash commit per member and marks every
  member merged; gitea-mq waits for the result and every member's merged
  state, then runs the same tree check. A stack GitHub will not merge is
  removed with GitHub's message and never fast-forwarded. With
  `fast-forward` landing, stacks keep GitHub's stack merge and its fallback.

On the merge-API build (without linear history), GitHub's 409 counts as a
conflict only when it says "Merge conflict". A 409 for a missing `workflows`
permission removes that PR with `missing_permission`; any other error fails
the whole build, which is retried, so nobody is ejected for it.

### Parallel batches

With `GITEA_MQ_BATCH_PARALLEL=2`, PRs queued while batch N tests form batch
N+1 at once, built on N's tested tip instead of the target, and tested at
the same time (upstream discussion: #178).

- N+1's result waits while N is undecided: N's culprit is in N+1 too, so a
  red N+1 ejects nobody yet.
- If N lands exactly as tested, the target is N+1's base and N+1 lands on its
  own result, without a rebuild. In squash-each mode the target gets the
  forge's own commits, so the check is that its tree equals N's tested tree.
- If N fails, bisects or lands only partly, N+1's runs are cancelled and it is
  rebuilt: on each new build of N while N is live, and on the target as it
  stands once N is done.
- Stacks still test alone: no batch is built on a stack, and a stack top at
  the head of the queue waits for its own turn. Late joiners only join the
  newest batch.
- `gitea_mq_batch_follower_rebuilds_total{reason}` counts the rebuilds
  (`base_rebuilt`, `base_not_landed`); each is logged with both batches.

### Finding the culprit

With `GITEA_MQ_BLAME_WORKFLOW=ci.yml` (GitHub), a batch of several PRs that
fails is not bisected first. Every PR is built alone on the target
(`gitea-mq-alone/<batch>-<build>/<pr>-<n>`) and the workflow is started on it,
twice, all at the same time, with two inputs: `base` (the target branch) and
`only` (a JSON list of the check runs that failed, as GitHub names them; the
workflow must run those checks and nothing else, and fail on a name it does not
know). Then:

- The PRs that fail both times, in the same job and in a file the batch's
  failure named, are ejected and the rest is rebuilt. When that is every PR,
  the comment says the cause is probably on the target branch.
- When every PR passes at least once, the failure was random or needs two PRs
  together: the batch is tested once more, and bisected if it fails again.
- Anything else (a run that was cancelled, failed elsewhere, could not start or
  takes over 30 minutes) falls back to bisecting.

The round is stored on the batch, so it survives a restart, and it ends when a
member is pushed to or leaves. It needs the App's **Actions: Read and write**
permission. Stacks are tested alone anyway and are not affected.

### Fail fast

With `GITEA_MQ_FAIL_FAST=true`, a GitHub Actions check run (app
`github-actions`) on the batch commit that concludes `failure`, `timed_out`
or `startup_failure` fails the batch at once: it takes the usual red path
(bisect, eject the culprit, land the rest) instead of waiting for a gate check
that only reports after the slowest job. This assumes every Actions job on a
batch branch must pass. `cancelled` does not count (gitea-mq's own cancels and
superseded runs produce it), nor do other apps' checks or commit statuses;
names in `GITEA_MQ_FAIL_FAST_IGNORE` never trip it. It works on the webhook and
on the poll, so a missed webhook still fails fast. The failed build's runs
still going are cancelled, which needs the App's **Actions: Read and write**
permission; without it gitea-mq logs that and carries on. Counted per check in
`gitea_mq_batch_fail_fast_total{check}`.

A PR removed for a red build gets a comment naming each failed GitHub Actions
job on the build, linked, with its first five failure annotations
(`path:line: message`, then "+N more"), or else the job's output title and
summary. The runner's own "Process completed with exit code N." is left out,
a finding repeated by several jobs is shown once, and required checks (a gate
that repeats its jobs' findings) come last. Without any failed job it names
the check that decided the build, as before.

Trade-offs and prerequisites:

- gitea-mq must be allowed to push to the protected target branch.
  - **GitHub**: the App is already a bypass actor on the `gitea-mq` ruleset it
    creates; no extra setup.
  - **Gitea**: add the API token's user to the branch protection's *push
    whitelist*. If you forget, every PR in the batch is removed with a comment
    naming the branch and the user to add.
- Without `GITEA_MQ_BATCH_LINEAR`, batched PRs land as **merge commits**
  regardless of the repo's configured merge style. A single PR that already contains the target tip is landed
  by fast-forwarding to its head (no merge commit, no extra CI run). Repos that mandate squash/rebase should set `GITEA_MQ_BATCH_LINEAR=true` or leave `BATCH_MAX=1`.
- A GitHub stack is tested alone and landed by GitHub's atomic stack merge
  instead of a fast-forward, which would leave every member above the bottom
  open. The repo's merge method decides the resulting commits.
- A semantic conflict between two PRs that bisection puts in different halves
  can land both (each half passes alone). This matches bors-ng; keep
  `BATCH_MAX` modest if it bothers you.
- If the forge does not detect a PR as merged within ~10s of the fast-forward,
  gitea-mq closes it with a "Merged as `<sha>`" comment. A stack is never
  closed this way.

Landings are verified, never assumed:

- After a fast-forward, gitea-mq reads the target branch back (up to ~15s) and
  counts the batch as landed only once the target contains the tested SHA. If
  the forge accepted the update but the branch never moved, every PR in the
  batch is removed with a comment naming the tested SHA and the actual tip,
  and the queue moves on. If the branch cannot be read at all, the batch is
  kept and the landing retried on the next check event.
- Before a batch is built for CI, and again right before it lands, gitea-mq
  checks every PR in it, and every member of a stack, against the target's
  rules: drafts, merge conflicts, requested changes or a missing approval,
  unresolved review threads where the target requires them resolved, and the
  required checks on the PR's own head. This matters because GitHub does not
  enforce a ruleset on an App that bypasses it. A blocked PR (or stack) is
  removed with a comment listing what blocks it, and the rest of the batch is
  retested without it. A required check still running on a head holds the
  landing until it finishes.
- A required check that the rules pin to an app (GitHub's `integration_id`)
  counts only when that app reports it.
- `commit_message_pattern` is not enforced. Require a PR title check instead.
- GitHub's stack merge answers `202` and runs in the background, where
  repository rules are only evaluated later. gitea-mq keeps the request's UUID,
  polls `GET /pulls/{n}/merge-async/{uuid}` alongside the members' merged
  state (for up to 60s plus 5s per member), and logs the result. If GitHub
  reports the merge `failed` and nothing merged, the stack lands like a
  batch: when the target is still the tested base and every member's head is
  in the tested commit, gitea-mq fast-forwards the target to it and closes
  each member with a "Merged as `<sha>`" comment quoting GitHub's failure. A
  merge still `pending` is never landed a second way. Otherwise the open
  members are reported with GitHub's result, `mergeable_state` and blockers,
  the stack is removed from the queue, and the queue moves on.

## Draft PRs

Draft PRs (including Gitea `WIP:` titles) are not queued until marked ready.
Converting a queued PR to a draft removes it from the queue.

## Issue dependencies (Gitea)

Gitea refuses to merge a PR with an open dependency, but batches land by
fast-forwarding the target, which bypasses that check. gitea-mq enforces it:

- A PR with an open dependency is not enqueued. Its `gitea-mq` status shows
  `Blocked by open dependency #N`; its merge intent is kept, so it is queued
  once the dependency closes.
- A queued PR that gains an open dependency is removed, intent kept.
- Right before a batch lands, members are checked again; those that gained a
  dependency are held back and the rest is re-tested.

The token must be able to read every repository a dependency may point to, as
Gitea omits unreadable ones.

## Repo selection

There are three ways to tell gitea-mq which repos to manage.

Static list, listing repos explicitly:

```bash
GITEA_MQ_REPOS=org/app,org/lib
```

Topic discovery: tag repos in Gitea with a topic (e.g. `merge-queue`) and let
gitea-mq find them. Any repo the API token has admin access to and that carries
the topic gets picked up. Repos are re-discovered periodically, so adding or
removing the topic on a repo is enough.

```bash
GITEA_MQ_TOPIC=merge-queue
```

Both: combine a static list with topic discovery. Explicitly listed repos are
always managed regardless of their topics.

```bash
GITEA_MQ_REPOS=org/critical-service
GITEA_MQ_TOPIC=merge-queue
```

## GitHub setup

gitea-mq talks to GitHub as a [GitHub App](https://docs.github.com/en/apps/creating-github-apps).
Use the [App creation helper](https://mic92.github.io/gitea-mq/) to pre-fill
the registration form, or register one manually with:

- Webhook URL: `${GITEA_MQ_EXTERNAL_URL}/webhook/github`, secret = `GITEA_MQ_GITHUB_WEBHOOK_SECRET`
- Repository permissions: Checks read & write, Commit statuses read, Contents
  read & write, Pull requests read & write, Administration read & write,
  Metadata read
- Subscribed events: `pull_request`, `check_run`, `status`, `installation`,
  `installation_repositories`

Generate a private key, then set `GITEA_MQ_GITHUB_APP_ID` and
`GITEA_MQ_GITHUB_PRIVATE_KEY_FILE`. On startup gitea-mq patches the App's
webhook URL and secret to match `GITEA_MQ_EXTERNAL_URL` /
`GITEA_MQ_GITHUB_WEBHOOK_SECRET`, so you can leave those fields blank when
registering the App. Install the App on the orgs/repos you want managed;
gitea-mq picks up every installation automatically. `GITEA_MQ_GITHUB_REPOS` is
optional and additive: listed repos stay managed even if the installation is
later removed.

## Queue labels

gitea-mq keeps one state label on each PR that has merge intent (auto-merge or
the merge label), so queue state is visible and filterable in the PR list:

| Label | Meaning |
|---|---|
| `mq/waiting` | Merge intent, but not queued yet: own CI not green or blocked by an open dependency |
| `mq/queued` | In the queue, waiting for its turn |
| `mq/testing` | Being tested on a merge branch (`GITEA_MQ_BATCH_MAX=1`) |
| `mq/batch-N` | Member of batch N; the label is deleted when the batch ends |
| `mq/merging` | Queue passed, waiting for the forge to merge |

Labels are created on first use. This needs write access to issues/PRs: the
Gitea token's `issue` scope, or on GitHub an App permission that allows
managing labels (Pull requests or Issues write). If
the forge answers 403, labelling is switched off for that repo and the queue
keeps working. On Gitea/Forgejo the labels are created as exclusive scoped
labels, so each transition is a single API call.

## Auto-setup

On startup, gitea-mq configures each managed repository:

- Gitea: adds `gitea-mq` as a required status check to all existing branch
  protection rules and creates a webhook for `status` and pull request events
  pointed at the service. Existing hooks are not modified.
- GitHub: enables `allow_auto_merge` and creates a `gitea-mq` repository
  ruleset that requires the `gitea-mq` check on the default branch (the App and
  repo admins are bypass actors). Add further target branches to the ruleset's
  include list if you queue PRs against more than the default branch.

If the GitHub App lacks the Administration permission, auto-setup is skipped
with a warning and the queue still runs against whatever the operator
pre-configured.

`GITEA_MQ_EXTERNAL_URL` is the externally reachable URL of gitea-mq itself
(e.g. `https://mq.example.com`), not the Gitea URL. It is used for webhook
auto-setup and as the target URL in commit statuses, which links to the
dashboard.

## Hiding merge branches from git clients

gitea-mq creates temporary branches under `gitea-mq/*` for CI testing. By
default these are visible to git clients and will be picked up by `git fetch`.
You can configure Gitea's git to hide them from the ref advertisement.

On NixOS, when `services.gitea` is enabled on the same host, the module
configures `uploadpack.hideRefs` for you. To turn that off:

```nix
services.gitea-mq.hideRefFromClients = false;
```

Elsewhere, run this as the Gitea system user (the user that owns the Gitea data
directory):

```bash
git config --global uploadpack.hideRefs refs/heads/gitea-mq/
```

This hides the branches from `git fetch` and `git ls-remote` but does not
affect the Gitea web UI, API, or webhook-driven CI. CI systems that need to
check out merge branches can still fetch them with an explicit refspec, e.g.
`git fetch origin gitea-mq/123`.

## CI configuration

Your CI must run on `gitea-mq/*` branches. For example, in a Woodpecker/Drone
pipeline:

```yaml
when:
  branch:
    - main
    - gitea-mq/*
```

gitea-mq needs to know which CI checks must pass on the merge branch before it
allows a merge. It resolves this in order:

1. Branch protection. If the target branch has protection rules with required
   status checks, those are used (excluding `gitea-mq` itself, to avoid a
   circular dependency).
2. `GITEA_MQ_REQUIRED_CHECKS`. If branch protection has no required status
   checks, or there is no branch protection at all, this comma-separated list
   is used as a fallback (e.g. `ci/woodpecker,lint`).
3. Any single success. If neither is configured, any single passing commit
   status on the merge branch is enough.

## Dashboard

A small web dashboard shows queue status across all managed repos, lets you
drill into individual repos to see queued PRs, and inspect check results per
PR. It auto-refreshes without JavaScript. There is also a `/healthz` endpoint
for monitoring.

Repo and PR pages live under `/repo/{forge}/{owner}/{name}` (e.g.
`/repo/github/org/app/pr/42`). Paths without the forge segment resolve as Gitea
for compatibility with links posted by older versions.

## Metrics

`/metrics` serves Prometheus metrics on the same listener as the dashboard.
Repo-scoped series carry `forge`, `owner` and `repo` labels; the queue and
batch gauges additionally carry the target `branch`.

| Metric | Type | Description |
|---|---|---|
| `gitea_mq_managed_repos` | gauge | Repositories currently managed |
| `gitea_mq_queue_entries{branch,state}` | gauge | Queue entries per target branch and `queued`/`testing`/`success` state |
| `gitea_mq_queue_oldest_entry_timestamp_seconds{branch}` | gauge | Enqueue time of the oldest entry (only while the branch queue is non-empty) |
| `gitea_mq_live_batches{branch,state}` | gauge | Live batches per target branch and `forming`/`testing` state |
| `gitea_mq_prs_enqueued_total` | counter | PRs added to the queue |
| `gitea_mq_prs_dequeued_total{reason}` | counter | PRs that left the queue: `merged`, `closed`, `retargeted`, `pushed`, `cancelled`, `draft`, `blocked`, `check_failed`, `timeout`, `success_timeout`, `conflict`, `error`, `not_landed` (the forge accepted a landing that never showed up), `not_mergeable` (the target's rules block the PR or a stack member), `push_rejected` (the forge refused a linear batch push of this PR), `merge_refused` and `missing_permission` (the forge refused this PR's merge) |
| `gitea_mq_merged_pr_queue_duration_seconds` | histogram | Enqueue-to-merge time for merged PRs |
| `gitea_mq_batch_builds_total` | counter | Batch branches built, including bisection rebuilds |
| `gitea_mq_batch_follower_rebuilds_total{reason}` | counter | Parallel batches rebuilt because the batch under them was rebuilt or did not land as tested |
| `gitea_mq_batch_fail_fast_total{check}` | counter | Batches failed early by their first failed GitHub Actions job (`GITEA_MQ_FAIL_FAST`). Has no series until a job first fails, so do not alert on its `increase()`; the other counters start at 0 |
| `gitea_mq_land_tree_mismatches_total` | counter | Squash-each landings that left the target on a tree other than the tested one |
| `gitea_mq_batch_build_errors_total` | counter | Batch builds that failed as a whole (clone, fetch, push) and are retried on the next tick |

Gauges are read from the database on each scrape. A branch appears once it has
had an entry since startup and then reports 0 when drained. Counters and the
histogram are per process and reset on restart. Standard Go runtime and process
metrics are included.

Queue length per branch:

```promql
sum by (forge, owner, repo, branch) (gitea_mq_queue_entries)
```

Example alert for a stuck queue:

```promql
time() - gitea_mq_queue_oldest_entry_timestamp_seconds > 4 * 3600
```

Example alert for a landing the forge silently dropped:

```promql
increase(gitea_mq_prs_dequeued_total{reason="not_landed"}[1h]) > 0
```

## Container

A multi-arch (amd64/arm64) image is published to
`ghcr.io/mic92/gitea-mq` (`:main`, `:vX.Y.Z`). It contains gitea-mq, git and
CA certificates; configuration is via the environment variables above. It needs
a PostgreSQL database; the bare-clone cache lives in `/var/cache/gitea-mq`.

```yaml
services:
  db:
    image: postgres:17-alpine
    environment:
      POSTGRES_USER: gitea-mq
      POSTGRES_PASSWORD: changeme
      POSTGRES_DB: gitea-mq
    volumes: [db:/var/lib/postgresql/data]
  gitea-mq:
    image: ghcr.io/mic92/gitea-mq:main
    ports: ["8080:8080"]
    environment:
      GITEA_MQ_DATABASE_URL: postgres://gitea-mq:changeme@db/gitea-mq?sslmode=disable
      GITEA_MQ_EXTERNAL_URL: https://mq.example.com
      GITEA_MQ_GITEA_URL: https://gitea.example.com
      GITEA_MQ_GITEA_TOKEN: ...
      GITEA_MQ_WEBHOOK_SECRET: ...
      GITEA_MQ_TOPIC: merge-queue
    volumes: [cache:/var/cache/gitea-mq]
volumes:
  db:
  cache:
```

Build it yourself with `nix build .#gitea-mq-docker` (produces an OCI archive;
load with `regctl image import` or `skopeo copy oci-archive:result docker-daemon:gitea-mq:latest`).

## NixOS module

```nix
{
  inputs.gitea-mq.url = "github:Mic92/gitea-mq";

  # In your NixOS configuration:
  imports = [ inputs.gitea-mq.nixosModules.default ];

  services.gitea-mq = {
    enable = true;
    giteaUrl = "https://gitea.example.com";
    giteaTokenFile = "/run/secrets/gitea-mq-token";  # file containing the API token
    repos = [ "org/app" "org/lib" ];
    databaseUrl = "postgres:///gitea-mq?host=/run/postgresql";
    webhookSecretFile = "/run/secrets/gitea-mq-webhook-secret";
    externalUrl = "https://mq.example.com";
  };
}
```

Real-world deployments:

- Gitea backend: [clan-infra](https://git.clan.lol/clan/clan-infra/src/branch/main/modules/web01/gitea-mq.nix), [dashboard](https://mq.clan.lol)
- GitHub backend: [Mic92/dotfiles](https://github.com/Mic92/dotfiles/blob/main/machines/eve/modules/gitea-mq.nix), [dashboard](https://mq.thalheim.io)

### NixOS module options

| Option | Type | Default | Description |
|---|---|---|---|
| `enable` | bool | `false` | Enable the service |
| `package` | package | `pkgs.gitea-mq` | Package to use |
| `giteaUrl` | string or null | `null` | Gitea instance URL; enables the Gitea backend |
| `giteaTokenFile` | path | - | File containing the Gitea API token |
| `webhookSecretFile` | path | - | File containing the Gitea webhook secret |
| `github.appId` | int or null | `null` | GitHub App ID; enables the GitHub backend |
| `github.privateKeyFile` | path | - | File containing the GitHub App private key (PEM) |
| `github.webhookSecretFile` | path | - | File containing the GitHub App webhook secret |
| `github.repos` | list of strings | `[]` | GitHub repos in addition to all installations |
| `github.pollInterval` | string or null | `null` | Override poll interval for GitHub |
| `repos` | list of strings | `[]` | Repos to manage (`owner/name`); optional when `topic` is set |
| `topic` | string or null | `null` | Discover repos by Gitea topic |
| `databaseUrl` | string | `postgres:///gitea-mq?host=/run/postgresql` | PostgreSQL connection string |
| `listenAddr` | string | `:8080` | HTTP listen address |
| `webhookPath` | string | `/webhook` | Webhook endpoint path |
| `externalUrl` | string | - | URL where Gitea can reach this service (for webhook auto-setup and commit status links) |
| `pollInterval` | string | `30s` | Poll interval |
| `idlePollInterval` | string | `15m` | Poll interval for repos without queued entries |
| `priorityLabel` | string | `""` | Label that moves a PR ahead in the queue |
| `checkTimeout` | string | `1h` | Check timeout |
| `skipQueueIfUpToDate` | bool | `true` | Skip merge-branch CI for PRs already rebased onto the target tip |
| `requiredChecks` | list of strings | `[]` | Fallback required CI contexts when branch protection has none |
| `refreshInterval` | string | `10s` | Dashboard refresh interval |
| `discoveryInterval` | string | `5m` | How often to re-discover repos by topic |
| `logLevel` | enum | `info` | Log level |

## Development

```bash
# Enter dev shell
nix develop

# Run tests (requires PostgreSQL, provided by the dev shell)
go test ./...

# Build
nix build

# Run NixOS integration test
nix build .#checks.x86_64-linux.nixos-test

# Format
nix fmt
```

## License

[MIT](LICENSE)
