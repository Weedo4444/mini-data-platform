# Agent work log

Every agent appends an entry after finishing its stage. The human adds notes where an agent
was wrong and had to be corrected – this is the most valuable part for the project defence.

Format:

```
## YYYY-MM-DD <agent> – task N
- What I did
- Artefacts: paths
- Problems / mistakes and how they were fixed
- Handover to: <next agent>
```

---

## 2026-11-24 analyst – task 1
- What I did: Discover (the repo had no data, specs, ADRs or services; reviewed the course guide, lectures 1-2, and the Debezium and star-schema labs) and Specify (5-block spec with a lifecycle `NEW → PAID → SHIPPED → DELIVERED / CANCELLED`, simulation event weights and rates, 16 acceptance criteria with commands, a DoR checklist, and 6 open questions for the Head of Data).
- Artefacts: `docs/specs/task-1.md`; `data/customers.csv` (60 rows), `data/products.csv` (40), `data/orders.csv` (120; status mix 88/10/7/7/8). Mixed types: int, NUMERIC with 2 and 3 dp, boolean, timestamp, text, and NULLs in `customers.city`.
- Problems / fixes: there was no shell, so the CSVs were written by hand. I checked row counts, the status distribution and the FK ranges with regex searches, and checked the totals (`quantity × unit_price`) by hand. In the first draft of the spec, AC7 contradicted the `SIM_MAX_EVENTS=0` (= run forever) definition and the UPDATE rate was miscounted (32 → 36). Both are fixed. I avoided commas inside values so naive CSV parsing cannot break.
- Handover to: Head of Data (approval of the spec and answers to the open questions), then `data-modeler`.
- Follow-up (same day): the Head of Data answered Q1–Q6. Q1, Q2 and Q6 were approved as proposed. Q3 was approved with an added `RESET_DATA`. Q4 changed: cancellation is now an UPDATE, plus a rare time-based purge (`SIM_PURGE_AFTER_SEC`). Q5 changed: `SIM_INTERVAL_SEC`, `SIM_MAX_EVENTS` (idle instead of exit, to avoid a restart loop under `unless-stopped`) and `SIM_MODE=normal|demo`. The spec now has a "Decisions (Head of Data)" section and a single env-var table, the weights were rebalanced (35/46/8/8/3), and the acceptance criteria were extended to AC1–AC21. Spec status: READY for design.
