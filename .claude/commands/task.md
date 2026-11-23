---
description: Run the full team flow (spec → model → design → build → review → release) for one project task
argument-hint: <task number 1-6>
---

Run project **Task $ARGUMENTS** with the agent team defined in `CLAUDE.md`. You are the orchestrator.
Delegate each stage to its subagent, pass the artefacts along, and do not write production code yourself.

0. Prepare: make sure the working tree is clean, create branch `task-$ARGUMENTS-<short-slug>` from `main`.
1. **Specify** – use the `analyst` subagent → `docs/specs/task-$ARGUMENTS.md`.
   ⏸ Show me a 5-line summary + open questions and WAIT for my approval.
2. **Design** – use `data-modeler` (Data model section), then `data-architect` (ADR + APPROVED / CHANGES NEEDED).
   If CHANGES NEEDED, loop back to the right agent (max 2 loops, then ask me).
   ⏸ Show me the key decisions (versions, serialization, layout) and WAIT for my approval.
3. **Build** – use `data-engineer` for code and `devops-engineer` for compose/infra.
   Run them in parallel only if they touch different files; otherwise engineer first, devops second.
4. **Review** – use `code-reviewer`. On REQUEST CHANGES, send the blocking items back to the author agent,
   then review again (max 2 rounds, then ask me).
5. **Release** – use `devops-engineer` to run the clean-start test and write the release handover.
6. Commit in logical steps with clear messages (spec, design, build, fixes), update README task checklist,
   and make sure every agent appended to `docs/agent-log.md`.
   ⏸ Show me: summary, evidence that it works, the review verdict, and the exact command to open a PR.
   Do NOT push or merge without my confirmation.
