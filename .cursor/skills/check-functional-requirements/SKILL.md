---
name: check-functional-requirements
description: >-
  Check a pipeline change against the functional requirements before calling
  it done. Use when deciding whether a job, file, or behavior matches FR-001
  through FR-020, or when requirements and architecture docs disagree.
---

# Check functional requirements

Documentation duties are in `.cursor/rules/documentation.mdc`. Business rules are in `.cursor/rules/data-engineering.mdc` and `.cursor/rules/data-modeling.mdc`. Sample data only; `.cursor/rules/project-standards.mdc` forbids loading a full dataset into the chat.

## Steps

1. Cite the `FR-00x` section and the matching item in `context/functional_requirements.md` §4.
2. Read the same topic in `context/techinical_requirements.md` and `context/architecture.md`. If they disagree, the requirements win for behavior; say so.
3. Check behavior, not only that a file exists. Bronze keeps original text. Later, missing money is null. ARR observations are not summed. Latest ARR is the latest observation date. Ambiguous companies stay unresolved.
4. Compare paths with the code. A partition is `dataset/YYYY/MM/DD`: `data/00_raw/flat_files/...` and `data/10_bronze/{articles,companies}/YYYY/MM/DD/`.
5. If a public contract or business rule changed, update the three context docs and `src/README.md` together.
6. Inspect samples, schemas, and counts.
