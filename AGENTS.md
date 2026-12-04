# Agent Instructions

## Git and pull requests

- Do not commit, push, or create a pull request without explicit instruction from the user.
- Permission for one of these actions does not extend to the others, and does not extend to later
  actions. Ask for permission every time.
- **Never commit or push directly on `main`, even if the user asks.** Stop, ask the user, and require
  a second explicit confirmation before doing so; otherwise create a branch.

## Release plan sync

- Before every push, cross-check the branch against `PLAN.md`, `PRD.md`, and
  `IMPLEMENTATION.md` for changes to scope, roadmap status, supported matrices, or release gates.
- Update `STABLE_RELEASE_CHECKLIST.md` before the push. At minimum refresh its last-reviewed
  stamp; also change every affected blocker, scope decision, deferral, or release gate.
- Never present deferred or partially implemented work as stable-release ready.

## Branches

- Branch names must use one of these prefixes only:
  - `feature/`
  - `chore/`
  - `fix/`
  - `docs/`
  - `research/`
  - `perf/`
- Choose the prefix that matches the work, then add a short descriptive name after it.
