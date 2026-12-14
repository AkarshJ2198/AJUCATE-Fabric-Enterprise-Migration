# AJUCATE Fabric Enterprise Migration Academy

A self-paced, enterprise-oriented learning path for Microsoft Fabric Data Engineering and Databricks-to-Fabric migration.

**Audience:** Data engineers, analytics engineers, and platform teams  
**Format:** 8 days × 4 hours instructor-led training, supported by guided labs, independent practice, daily homework, and a capstone  
**Training environment:** Microsoft Learn/Skillable DP-700 lab environment plus AJUCATE custom exercises  
**Scenario:** A synthetic manufacturing and supply-chain enterprise

## Learning outcomes

By the end of the academy, participants will be able to:

- Assess a Databricks-oriented lakehouse workload for migration to Microsoft Fabric.
- Design a Fabric workspace and OneLake/Lakehouse medallion architecture.
- Ingest files and build repeatable Bronze, Silver, and Gold processing.
- Implement metadata-driven and incremental processing patterns.
- Refactor PySpark and Delta Lake transformations for Fabric notebooks.
- Implement deduplication, MERGE, SCD patterns, schema evolution, and data-quality checks.
- Build curated analytical models and validate business KPIs.
- Apply monitoring, governance, Git integration, and deployment practices.
- Demonstrate an end-to-end migration in the capstone.

## Important environment design

The official Skillable environment is treated as a **temporary execution environment**. This repository is the durable source for starter files, instructions, datasets, and recovery assets.

The custom labs are designed to avoid dependence on a participant-managed SQL Server or persistent VM storage. Source-system behavior is simulated using versioned CSV/JSON files. Participants create or recreate Fabric Lakehouses and tables from the instructions and retain their own checkpoints outside the temporary lab VM.

> CDC exercises use staged change files to teach CDC-style processing. They do not claim to implement native SQL Server CDC.

## Start here

1. Read [Learning Path](LEARNING_PATH.md).
2. Complete [Lab 00 – Environment Setup](00_Getting_Started/Lab_00_Environment_Setup.md).
3. Review the [business scenario](01_Business_Scenario/Business_Requirements.md).
4. Follow the daily labs in order.
5. Save your own completed notebooks and evidence to a personal repository or approved storage. Do not push participant work into this shared starter repository.

## Repository map

- `00_Getting_Started/` – access, setup, and recovery.
- `01_Business_Scenario/` – manufacturing scenario, data dictionary, and target architecture.
- `02_Datasets/` – synthetic source and change-file datasets.
- `03_Databricks_Reference/` – source-platform examples and migration exercises.
- `04_Daily_Labs/` – day-by-day lab manuals.
- `05_Fabric_Notebooks/` – starter notebook source and reusable patterns.
- `06_Pipeline_Assets/` – orchestration design assets.
- `07_SQL_Scripts/` – validation and analytical SQL.
- `08_Assignments/` – daily homework and independent challenges.
- `09_Expected_Results/` – learner-safe validation expectations.
- `10_Recovery_Packages/` – reset and restore guidance.
- `11_Capstone/` – end-to-end migration brief and submission checklist.

## Lab conventions

Each lab includes a business context, objectives, prerequisites, estimated duration, architecture, numbered steps, code walkthroughs, expected results, validation, troubleshooting, practice, challenge, homework, and a completion checklist. Where a feature depends on tenant capacity, permissions, or a connector, the lab calls this out and provides a notebook/file-based alternative where practical.

## Responsible use

All included data is synthetic. Do not commit customer records, credentials, access tokens, connection strings, or confidential client materials. Check the tenant's current capabilities and organizational policy before enabling Git integration, deployment pipelines, or other workspace features.

## Support

During the client engagement, participant questions and lab issues can be collected through the agreed training support channel for the 1–2 week post-training support period.
