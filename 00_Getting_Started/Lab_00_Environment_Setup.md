# Lab 00 – Environment Setup and Recovery

**Estimated time:** 45–60 minutes  
**Mode:** Learn + guided validation  
**Purpose:** Prepare a repeatable workspace and understand how to recover after a temporary lab VM reset.

## Objectives

- Access the learner repository and retrieve the starter assets.
- Verify access to the assigned Fabric/Skillable environment.
- Create the required workspace and Lakehouse items where permissions allow.
- Confirm that CSV/JSON files can be uploaded and read.
- Understand what must be saved outside the temporary VM.

## Prerequisites

- Assigned Skillable DP-700 environment and Fabric access.
- Browser access to GitHub.
- Permission to create or use the designated Fabric workspace and Lakehouse.
- A personal approved location to store your own completed work and evidence.

## Architecture

GitHub (durable starter pack) → browser download/upload → Fabric Lakehouse/OneLake (lab execution) → Fabric notebooks and pipelines.

The Skillable VM is a temporary workstation, not the permanent storage location for your work.

## Steps

1. Open the public [AJUCATE learner repository](https://github.com/AkarshJ2198/AJUCATE-Fabric-Enterprise-Migration).
2. Select **Code → Download ZIP**, or clone the repository if Git is available.
3. Extract the ZIP to the temporary workstation.
4. Open the assigned Fabric portal from the Skillable instructions. Confirm that the account and workspace shown are the assigned training resources.
5. Create or open a workspace named according to the instructor's naming convention. Do not create extra workspaces if the lab environment restricts this.
6. Create a Lakehouse named `lh_manufacturing_bronze`. If the training design uses separate Lakehouses, also create `lh_manufacturing_silver` and `lh_manufacturing_gold`.
7. Open the Bronze Lakehouse and locate its Files area. Upload one small CSV from `02_Datasets/Initial_Load/` when the dataset pack is available.
8. Create or open a notebook and attach it to the intended Lakehouse.
9. Run a simple file listing/read test using the path guidance in the relevant day lab. Do not assume local VM paths are Fabric paths.
10. Record the workspace, Lakehouse names, and successful access checks in your own lab notes. Do not record passwords or tokens.

## Recovery and persistence

After a Skillable reset, assume local downloads, extracted files, notebook drafts, and VM-local notes may be lost.

- Re-download the starter ZIP from GitHub.
- Recreate Fabric items if the training tenant has also been reset.
- Re-upload the required starter files.
- Re-run the lab's setup cells and validation checks.
- Restore your personal work only from your own approved backup location.

At the end of each day, save notebook source/export files and screenshots or text evidence to your own approved location. The shared public repository is read-only starter material for participants.

## Troubleshooting

| Symptom | Check |
|---|---|
| Fabric workspace is not visible | Confirm the signed-in account and assigned Skillable instructions; ask the trainer to verify workspace assignment. |
| Cannot create a Lakehouse | The assigned workspace role or capacity may not permit it; report the exact sanitized message. |
| Upload fails | Check file size, supported file type, and that you are using the Lakehouse Files area. |
| Notebook cannot attach | Confirm the notebook and Lakehouse are in a compatible workspace and that your role permits the operation. |
| Work disappears after reset | Restore from your personal checkpoint; do not expect VM-local persistence. |

## Completion checklist

- [ ] Repository downloaded.
- [ ] Assigned Fabric environment opened.
- [ ] Required workspace and Lakehouse access verified.
- [ ] Test file upload/read completed where permitted.
- [ ] Personal checkpoint location identified.
- [ ] Recovery steps understood.
