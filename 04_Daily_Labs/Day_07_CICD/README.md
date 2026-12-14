---
lab:
  title: 'Secure, govern, and deploy Northstar Fabric assets'
  module: 'Apply workspace governance, Git integration, deployment controls, and release validation'
---

# Day 7 – Security, governance, Git integration, and CI/CD

**Estimated duration:** 4 hours

## Scenario

Northstar is preparing to promote its data platform from development to test and production. The team must protect data, track changes, deploy assets consistently, and recover from a failed release.

## Learning objectives

- Apply least-privilege workspace access.
- Understand OneLake and item-level access concepts.
- Inspect lineage and governance.
- Connect a Fabric workspace to Git where supported.
- Use deployment pipelines where enabled.
- Define release validation and rollback steps.

## Prerequisites

1. Complete Days 2–6.
2. Have access to the training workspace.
3. Git integration and deployment pipeline capabilities depend on tenant settings, workspace role, and capacity. If unavailable, complete the design and evidence tasks and record the limitation.
4. Use the [NB_07_Northstar_Release_Validation.py smoke-test notebook](../../05_Fabric_Notebooks/Operations/NB_07_Northstar_Release_Validation.py) after deployment, where notebook execution is available.

## Task 1 – Review workspace roles

1. Open Microsoft Fabric and navigate to your training workspace.
2. Select **Workspace access** or **Manage access** from the workspace menu.
3. Review the available roles: Admin, Member, Contributor, and Viewer.
4. Do not change other learners' access.
5. Create a role mapping document for a typical team:

| Persona | Suggested role | Reason |
|---|---|---|
| Platform administrator | Admin | Workspace and access administration |
| Data engineering lead | Member | Manage workspace content and collaboration |
| Data engineer | Contributor | Create and modify data assets |
| Business analyst | Viewer | Consume approved content |

6. Explain why not every learner should receive Admin or Member permissions.

## Task 2 – Review Lakehouse security and data access

1. Open `lh_northstar_manufacturing`.
2. Review the Lakehouse item permissions and any available OneLake data access controls.
3. Identify which users should be able to read Bronze, Silver, and Gold.
4. Document a proposed separation:
   - Engineering team: Bronze and Silver write access.
   - Curated data consumers: Gold read access.
   - Platform administrators: administrative access.
5. Do not grant broad permissions in a shared training workspace.
6. Record tenant limitations if granular controls are not enabled.

## Task 3 – Inspect lineage

1. Open the workspace lineage view from the workspace toolbar/menu.
2. Locate the Lakehouse, notebooks, pipeline, semantic model, and report created in earlier labs.
3. Follow the lineage from source Lakehouse tables through Gold to the semantic model/report.
4. Capture a screenshot or write down the dependencies.
5. Identify any assets that are not represented in lineage and explain why.

## Task 4 – Connect the workspace to Git (if enabled)

1. Open **Workspace settings**.
2. Locate **Git integration**.
3. Select **Connect to Git**.
4. Choose GitHub as the provider if available.
5. Authorize the connection when prompted.
6. Select the account, repository, and branch approved by the trainer.
7. Select the folder if the integration asks for a directory.
8. Complete the connection and review the Git status panel.
9. If the workspace cannot connect because of permissions or tenant settings, record the error and complete the release design in the next task.

> [!IMPORTANT]
> Do not connect the shared learner workspace to the trainer's private solution repository. Use the approved participant repository or a designated training branch.

## Task 5 – Review deployment pipeline concepts

1. From the Fabric workspace, locate **Deployment pipelines** or the deployment-pipeline experience.
2. If you have permission, create or open a training pipeline named `Northstar_Release_Pipeline`.
3. Define Development, Test, and Production stages.
4. Assign the training workspace to Development.
5. Review which Fabric items can be deployed and which settings require environment-specific configuration.
6. Do not deploy to a real production workspace.

If deployment pipeline creation is unavailable, draw the same three-stage release flow in your notes and identify the required approvals.

## Task 6 – Prepare a release checklist

Create a file named `Northstar_Release_Checklist.md` with:

- Change request and release identifier.
- Source Git commit/branch.
- Notebooks and pipeline assets changed.
- Lakehouse/table schema changes.
- Data validation results.
- Capacity and permission checks.
- Environment-specific connection settings.
- Deployment approver.
- Smoke-test results.
- Rollback steps.

## Task 7 – Simulate a failed release and rollback plan

1. In your release checklist, describe a scenario where a notebook deployment changes a column name used by a Gold fact.
2. Identify the failure symptoms in the semantic model/report.
3. Define how you would stop the release and restore the last known good version.
4. Define the data recovery steps if the new notebook already wrote incorrect records.
5. Specify who approves the rollback and who communicates the impact.

Do not deliberately break a shared workspace.

## Task 8 – Execute release smoke tests

1. After the release candidate is available in the workspace, create a Fabric notebook named `NB_07_Northstar_Release_Validation`.
2. Attach `lh_northstar_manufacturing`.
3. Open the [NB_07_Northstar_Release_Validation.py source](../../05_Fabric_Notebooks/Operations/NB_07_Northstar_Release_Validation.py).
4. Copy the cells into the Fabric notebook and run them in order.
5. Confirm all required tables exist.
6. Confirm SalesOrderDetailID is unique and non-null in the Sales fact.
7. Confirm CustomerID and ProductID foreign keys resolve to Gold dimensions.
8. Review the release validation log and capture the result.
9. If a required asset is missing or a smoke test fails, mark the release as blocked and follow the rollback plan.

## Practice exercise

Create a permission matrix for the Northstar personas and data layers. Include the reason each permission is required.

## Challenge

Design a promotion strategy using Git branches and Dev/Test/Prod stages. Include automated validation gates, manual approval, environment-specific configuration, and a rollback trigger.

## Homework – Release and access pack

Submit the workspace role matrix, Lakehouse access proposal, lineage evidence, release checklist, and rollback plan. If Git integration or deployment pipelines were unavailable, include the observed limitation and a practical alternative release process.

## Completion checklist

- [ ] Workspace roles reviewed.
- [ ] Least-privilege role mapping documented.
- [ ] Lakehouse data access strategy documented.
- [ ] Lineage inspected.
- [ ] Git integration attempted or limitation recorded.
- [ ] Deployment pipeline stages reviewed or documented.
- [ ] Release checklist completed.
- [ ] Failed release and rollback plan documented.
