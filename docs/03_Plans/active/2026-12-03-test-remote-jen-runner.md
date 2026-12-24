# Plan: a runner for Django scenario tests on jen (not wired into any config)

Notation: `G` is the command name of the gate tool; its name is kept out of this public
file, so paths and commands below are written with `$G` (for example `.$G/project.json`,
`scripts/${G}_remote_jen.py`).

## Goal

The gate's spec verbs (`spec red`, `spec verify`) can run the project's Django scenario
tests on a host that has a container runtime, so a bound test is judged by a runner the gate
trusts. Today the gate's confined sandbox cannot reach dockerd
("Cannot connect to the Docker daemon at unix:///var/run/docker.sock"), so those verbs
cannot run Django-bound scenarios here at all.

## Constraints

- **This PR changes no gate or config.** `.$G/project.json` is byte-identical to main:
  it does not set `test.remote` (a test fails if a `remote` key appears). The PR adds a
  runner script, its container script, the shim, its tests, this plan and one fixture.
  Nothing is routed to jen unless a person makes the local edit below.
- Why `test.remote` is not committed: the gate tool reads it only from `.$G/project.json`
  (no environment or flag override) and applies it to every verb (`spec verify`, `do gate`,
  `land`, `harden`, the loop gate). The runner serves only Django scenarios, so a committed
  entry would send everything else to a runner that refuses it, and would break the guard
  script's count (`scripts/${G}_guards.py` runs `spec verify` over all specs).
- It does not loosen any sandbox setting (`deny_read`, `env_allow`, `allow_hosts`).
- One run at a time: a run takes a lock directory on jen first (`cmd /c mkdir`, which fails
  if it exists) that records a short commit and a start time. A second run prints whose lock
  it is and whether a container is running, and exits 4 before it sends or deletes anything
  (3 if jen cannot be reached or the lock script fails). The lock is released afterwards only
  if `wslc ps` works and no `fn-wslc-test-remote` container is running; otherwise it is kept
  and the run says so.
- If the gate tool kills the runner (timeout, SIGTERM, SIGKILL) the cleanup does not run: the lock
  stays on jen and every later run exits 4 at the lock step (fail closed). On Ctrl-C the
  cleanup runs and keeps the lock if the container still runs; a kept lock also makes the
  next run exit 4 at the lock. The work-directory removal check (exit 3) is only reached
  after someone clears the lock by hand. Whether SIGINT leaves the container running is
  unverified. A stale lock is never cleared automatically: check no
  `fn-wslc-test-remote` container is running, then remove
  `C:\Users\Administrator\fn-wslc\remote\lock` by hand.
- Postgres and Redis are long-lived containers shared by every run. Redis databases 14 and
  15 are RESERVED for these runs and flushed (`FLUSHDB`) at the start of each: nothing else
  on jen may use them (as of the last look only the postgres/redis pair ran there; not
  looked at again). Each run waits for `pg_isready` and a Redis `PING` (up to 120 s, exit 3
  on timeout) first. The flush goes through `wslc exec` in the Redis container, which
  already mounts the secrets; the password is read inside the container and never printed.
  No `--keepdb`, so each Django run creates and drops its test database. Anything a test
  writes outside those two Redis databases or the test database persists on jen. The source
  tree and `payload.tar` of the last run also stay on jen until the next run clears them.
- Exit codes: the command's own status only when the container printed its marker
  `ran at commit <id>` (the runner checks the container's output for that exact line); the
  marker is what separates a command that exited 3 or 4 from a runner failure with the same
  number. 3 for anything on the runner side (jen unreachable, scp/ssh missing or dropped
  mid-run, `git archive` failing, the archive of another commit, a commit on no remote
  branch, a failed unpack or start, no marker); a 255 after the marker also returns 3 (fails
  closed); 4 for a held lock. The full commit id is printed only by the container, once it
  is up; every earlier message omits it.
- The run step sets `$ErrorActionPreference = 'Continue'` and keeps the container line and
  `exit $LASTEXITCODE` outside the `try`, so Windows PowerShell 5.1 under sshd cannot turn a
  native program's stderr (Django's progress output) into an error record that exits 3 after
  the marker.
- The commit must be on a remote branch (`git for-each-ref --contains <commit>
  refs/remotes`). Tested against a real temp repo for a pushed commit, a local-only commit,
  and a push to `refs/heads/<G>-gate/<12hex>` on a named remote (which creates
  `refs/remotes/<remote>/<G>-gate/<12hex>`); that is the `do gate` path only.
- Scope: `test.remote` is used by every <G> verb that runs tests or gates on a project
  with a remote (`<G> land`, the loop gate, `harden`, `spec red/seal/verify`, every bound
  scenario). The runner serves only the Django scenario commands: a <G> batch (the gate tool's
  `batch_script_for`: a header line naming the commit (newer builds only), then each command between markers as
  `bash -o pipefail -c '<cmd>' </dev/null 2>&1`) for this commit in which every command is
  `<prefix>; python3 scripts/${G}_test.py
  forward_netbox/tests/<file>.py <Class.method>` or `python -m invoke test-isolated
  --test-label <label>`. Anything else (scenarios under `scripts/tests/`, gates, `harden`'s
  command, a batch for another commit, extra lines, anything appended) is refused with exit 3
  before the lock or any send: the image has no dev dependencies (`invoke` is dev-only) and
  no `.git`, so running them would give a false red. Run those with `--local` or without the
  remote. Forms other than the two above that <G> might send are not served (fail
  closed); only the call sites in its `test_exec.rs` were read.
- Output: the run step reads bytes and decodes UTF-8 with replacement, so an OEM-code-page
  byte cannot lose the output. Django writes its results to stderr; the container script
  runs `exec 2>&1` (marker line still first), and PowerShell is started with
  `-NonInteractive -OutputFormat Text`, so CLIXML wrapping should not occur. That last part is
  text-only: the first live run must capture the raw output and check the `Ran N tests`
  line is readable. There is no progress output until the run ends (the output comes back
  at once). Any unexpected exception in the runner prints its type and returns 3.
- The container gets `REDIS_DATABASE=14` and `REDIS_CACHE_DATABASE=15` on its `wslc run`
  line, so a Django call that does not go through the shim still uses the reserved databases.
- The Django test database `test_netbox` on `fn-wslc-postgres` is shared with any manual
  suite run on jen; `--noinput` would drop it mid-run. Do not run both at once; a distinct
  test database name is a possible later change.
- An ssh status of 255 at the lock step may come after the lock script ran; the message
  says a lock may have been taken and where to look.
- The trial image `fn-wslc-netbox:trial` pins its own Python dependencies; a commit that
  changes them is tested against the image's, not its own, until the image is rebuilt.
- The sent tree is a `git archive`: it has no `.git`, so tests that need git history fail
  here.
- Not run live: no PowerShell runs here (no `pwsh`), so every `test_text_*` test only greps
  the PowerShell text, and the `wslc exec` lines are checked by that and by reading jen's
  Redis container (it mounts `/run/secrets`). Behaviourally tested (fake ssh/scp, real bash,
  real git): exit-code mapping, which script goes in which step, the marker decision,
  OSError at each step, the credential check on everything sent, the container script under
  bash, `git archive`/`get-tar-commit-id`/`for-each-ref`. The first live run needs a person
  or the coordinator: jen up and idle, one run, container only, nothing left behind, Craig
  told afterwards.
- Approval: Craig (2026-12-03), as relayed to the session: "ok mcp should be good now. you
  have my approval, but we are supposed to be autonomous here" and "no, we don't wait on me
  remember. you message the other agents to solve this", read as approval of the jen
  `test.remote` runner.
- Jen must never run a stranger's commit. The container mounts `fn-wslc\secrets`, so the
  tested commit's code can read the stack's secrets; only commits of this repository that a
  reviewer has seen may be sent.
- The runner and the `invoke` shim come from the checkout that runs the gate, not from the
  commit under test.
- Expect slow runs: each Django test creates and drops a fresh test database (no
  `--keepdb`), so a 19-test spec is 19 migration cycles. Check the gate tool's time limits
  before the first live run.
- Exit codes: every runner-side failure is 3, including a bad `--commit`, an argument error
  and an ssh killed by a signal. A held lock is the one exception and exits 4. The gate tool
  ignores the status and decides from the commit id and the batch markers in the output
  (its `test_exec.rs`), so 3 versus 4 is for people and scripts only.

## Procedure (the only way the runner is used)

Run in bash, in the private clone, with `G` set. Nothing here is committed to the PR branch.

(a) `spec red <adr> <commit>` takes the commit you name, not the working tree. The working
tree's `.$G/project.json` is read only for its test settings, so an UNCOMMITTED edit routes
red through the runner, and the recorded red commit is the named commit. The remote preflight
checks only that the commit is on a remote-tracking ref, not that the tree is clean.

```
G=<gate tool command>; cd <private clone>; git pull -q
E=$(mktemp)
cat > "$E" <<'PYEOF'
import os
g = os.environ["G"]
p = f".{g}/project.json"
t = open(p).read()
old = f'"py": "python3 scripts/{g}_test.py {{file}} {{name}}"\n    }}'
new = (f'"py": "python3 scripts/{g}_test.py {{file}} {{name}}"\n    }},\n'
       f'    "remote": "python3 scripts/{g}_remote_jen.py --commit {{commit}} --cmd {{cmd}}"')
assert old in t
open(p, "w").write(t.replace(old, new))
PYEOF
python3 "$E"
$G spec red <adr> <commit>
git checkout -- .$G/project.json      # revert; `git diff` must show nothing for that file
```

(b) `spec seal` runs no tests, so `test.remote` is irrelevant to it.

(c) `spec verify` without `--local` refuses when tracked files differ from HEAD ("a remote
run tests HEAD, not this tree"), so verify needs the setting committed and pushed. Use a
throwaway branch on top of the PR head, and report the result as "verified at <throwaway
sha> = PR head <sha> + test.remote in project.json; tree otherwise identical (git diff shows
only .$G/project.json)", never as a verify at the PR head:

```
git switch -c tmp/verify-9 <pr head>
python3 "$E"
git commit -qam "tmp: test.remote for one verify (never merged)"
git diff <pr head> --stat                       # only .$G/project.json
git push <private remote> tmp/verify-9
$G spec verify <adr>
git push <private remote> --delete tmp/verify-9
git switch <pr branch> && git branch -D tmp/verify-9
```

(d) Do not use `do gate` for this: it builds its candidate from the working tree and would
carry the edit into the pushed candidate.

(e) Red and seal records bind a commit and file hashes, not the config, so they stay valid at
the merged tree. CI's `spec verify` at merge runs locally with the merged config (no
`test.remote`), which cannot run the Django scenarios: a known design gap.

Untested on the pinned build (26.11.23, older than origin/main): (a) to (e) come from reading
main's `spec_ledger.rs` and `test_exec.rs`; the first live run must confirm them. The pinned
build's batch has no runner header line (newer builds add one); the runner accepts both, and
`scripts/tests/test_${G}_remote_jen_fixtures/pinned_batch.sh` is a batch captured read-only from the pinned build.

## Gap, and who decides

A way to set `test.remote` without committing it (an environment variable or a flag), and
`--local` in the commit hook's hint, would remove the throwaway branch. It is recorded as a
request to the gate tool's owners; Craig decides whether it is built (the gate tool's session
will not build it). Until then the procedure above is the way.

## Touched Surfaces

- `scripts/${G}_remote_jen.py`, `scripts/${G}_remote_jen_container.sh`,
  `scripts/${G}_remote_jen_shim/invoke/`: the runner, its container script and the shim that
  answers `invoke test-isolated --test-label X` with Django's test runner. They sit under
  the private path prefix `scripts/${G}_`.
- `scripts/tests/test_${G}_remote_jen.py` and `scripts/tests/test_${G}_remote_jen_fixtures/pinned_batch.sh`.
- No gate or config file: `.$G/project.json` is unchanged (tested).

## Approach

Used through a template (`python3 scripts/${G}_remote_jen.py --commit {commit} --cmd {cmd}`)
that runs locally with bash from the repository root. The script validates the 40-hex
commit, archives it, checks that `git get-tar-commit-id` on the archive equals `--commit`
(otherwise it sends nothing), adds `.remote-commit` taken from that id, the command, the
container script and the shim, sends one tar to jen over scp, and runs the existing
`fn-wslc-netbox:trial` image on the `fn-wslc-net` network with the postgres and redis
containers. The container prints `ran at commit <id>` from the extracted tree, then runs the
command; the runner returns its exit status only after seeing that line.

## Validation

- `python3 -m unittest scripts.tests.test_${G}_remote_jen` (86 tests; those named
  `test_text_*` only grep the PowerShell text). Each new behaviour was broken once and
  caught, except where noted above. None of the tests runs anything on jen.
- The project's test commands use `invoke` in one place only (`scripts/${G}_test.py`,
  `python -m invoke test-isolated --test-label X`), which the shim translates.
- Not run: any test on jen. The first real run is `spec red` for one scenario, per the
  procedure, after the owner approves the host.

## Rollback

Delete the files named under Touched Surfaces. On jen, delete
`C:\Users\Administrator\fn-wslc\remote`.

## Decision Log

- Fetching from the forge on jen was rejected: the repository is private and jen holds no
  read credential, and copying one to someone else's PC needs the owner's word.
- Parsing `{cmd}` into one Django label was rejected: the gate tool sends one script holding
  every test's command with markers, so the shim answers the project's own runner instead.
- `unconfined` was rejected as a first step: it removes the confinement for every test.
- Committing `test.remote` was rejected (see Constraints): it routes every verb to a runner
  that serves only Django.
