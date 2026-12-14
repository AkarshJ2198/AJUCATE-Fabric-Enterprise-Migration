# 8-Day Learning Path

Each day is planned for approximately four hours. The instructor may adjust the balance between explanation, guided implementation, independent practice, and review based on participant experience and the capabilities enabled in the Skillable tenant.

| Day | Theme | Hands-on outcome |
|---|---|---|
| 00 | Environment readiness (pre-course) | Participant verifies access, downloads the lab pack, and understands reset/recovery. |
| 01 | Architecture assessment and migration planning | Maps the source Databricks-style workload to a Fabric target design. |
| 02 | File ingestion and Bronze layer | Loads synthetic CSV/JSON source files and validates Bronze Delta tables. |
| 03 | Metadata-driven orchestration and incremental processing | Uses metadata, parameters, watermarks, staged change files, and restart-safe patterns. |
| 04 | Databricks-to-Fabric notebook migration | Refactors PySpark/Delta transformations and validates MERGE, deduplication, and SCD patterns. |
| 05 | Silver/Gold modelling and analytics | Builds curated dimensions/facts and validates manufacturing and supply-chain KPIs. |
| 06 | Data quality, monitoring, and optimization | Implements quality gates, quarantine, reconciliation, and performance review. |
| 07 | Governance, Git, and deployment | Reviews workspace access, lineage, source control, and deployment lifecycle. |
| 08 | End-to-end migration capstone | Delivers an assessed source-to-analytics migration with operational evidence. |

## Recommended four-hour rhythm

- 30 minutes – concept and business context.
- 60 minutes – instructor demonstration and guided build.
- 90 minutes – self-paced hands-on lab.
- 45 minutes – practice challenge and troubleshooting.
- 15 minutes – checkpoint, evidence capture, and homework briefing.

## Learning modes

- **Learn:** Follow the guided instructions and explanations.
- **Practice:** Complete a similar task independently; hints and validation criteria are provided.
- **Challenge:** Solve a production-style variation with less guidance.

## Assessment

The capstone is assessed against architecture, ingestion/orchestration, PySpark/Delta implementation, incremental/SCD handling, data quality/reconciliation, Gold/analytics, governance/deployment, and operational readiness. The detailed scoring rubric is maintained in the trainer-only repository and is not published here.

## Platform and compatibility notes

The official DP-700 Skillable labs supplement this custom learning path; they are not replaced by it. Menu labels and available Fabric capabilities can change. Validate the target tenant and lab image before delivery. Do not assume a connector, Git integration, deployment pipeline, or workspace permission is enabled. Use the file/notebook pathway where a specific connector is unavailable.

The source datasets are files in this repository. No external SQL Server is required. Staged incremental/CDC files are simulations, not a live transactional CDC feed.
