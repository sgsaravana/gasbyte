# Agent Instructions

## Git and pull requests

- Do not commit, push, or create a pull request without explicit instruction from the user.
- Permission for one of these actions does not extend to the others, and does not extend to later
  actions. Ask for permission every time.
- **Never commit or push directly on `main`, even if the user asks.** Stop, ask the user, and require
  a second explicit confirmation before doing so; otherwise create a branch.

## Documentation sync

- When a change alters scope, roadmap status, supported matrices, or release gates, update
  `documentation/PLAN.md`, `documentation/PRD.md`, `documentation/IMPLEMENTATION.md`, or
  `documentation/RELEASE_CHECKLIST.md` in the same change.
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
