# Team of agents and RACI

The project reproduces the data-team model from the course lectures with Claude Code subagents
(`.claude/agents/`). The human is the Head of Data / product owner and approves every handover.

| Lecture role | Agent | Main artefact |
|---|---|---|
| Data Analyst / Consultant | `analyst` | `docs/specs/task-N.md` (5-block spec), CSV data |
| Data Modeler | `data-modeler` | Data model + source-to-target mapping |
| Data Architect | `data-architect` | ADRs in `docs/adr/` |
| Big Data Engineer | `data-engineer` | simulator, connector, consumer, Spark jobs |
| DevOps / DataOps | `devops-engineer` | docker-compose, init, smoke test, release report |
| Reviewer (second engineer) | `code-reviewer` | `docs/handovers/task-N-review.md` |
| Head of Data / owner | human | approvals, merges |

Roles from the lectures intentionally not used: Data Scientist, ML Engineer, AI Engineer –
the project has no predictive model (out of scope of tasks 1-6).

## RACI (A accountable, R does the work, C consulted, I informed)

| Stage | Human | Analyst | Modeler | Architect | Data Eng. | DevOps | Reviewer |
|---|---|---|---|---|---|---|---|
| Specify | A | R | C | C | I | I | |
| Design | C | C | R | A/R | C | C | |
| Build pipelines | I | I | C | C | A/R | C | |
| Build platform | I | | | C | C | A/R | |
| Review | I | C | C | C | I | I | A/R |
| Release | A | I | | I | C | R | I |
