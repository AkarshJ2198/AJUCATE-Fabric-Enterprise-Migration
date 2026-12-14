# Recovery Guide – Temporary Skillable Environment

## Core rule

Treat the Skillable VM as disposable. GitHub is the durable source of lab starter materials; the participant's own approved storage is the durable location for completed work.

## Before ending each session

1. Save notebook source or export where supported.
2. Save pipeline definitions/configuration or capture the reproducible steps.
3. Record the last completed lab step and validation outcome.
4. Save screenshots or text evidence without secrets or personal data.
5. Store your checkpoint outside the temporary VM.

## After a VM reset

1. Reopen the learner repository and download the latest ZIP.
2. Recreate your local working folder.
3. Sign in to the assigned Fabric environment.
4. Recreate workspace/Lakehouse items if the tenant was reset.
5. Re-upload source data from the repository.
6. Re-run setup and initialization cells in order.
7. Restore your own exported notebook/code from your personal checkpoint.
8. Re-run validation before continuing.

## What this course does not assume

- Persistent local VM disks.
- A participant-managed SQL Server.
- A live Databricks workspace.
- A production connection to a client source system.

Incremental and CDC-style source changes are represented by staged files. These are useful for migration pattern exercises but are not native source-system CDC.
