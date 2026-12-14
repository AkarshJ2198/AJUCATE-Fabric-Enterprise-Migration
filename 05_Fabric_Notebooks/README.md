# Notebooks – Northstar Manufacturing

All notebook source files are provided as Python scripts so participants can inspect, copy, version, and restore them. In Fabric, create a notebook, attach `lh_northstar_manufacturing`, then copy the sections/cells from the corresponding file into notebook code cells.

## Execution order

1. `Bronze/NB_01_Northstar_Bronze_Ingestion.py`
2. `Silver/NB_02_Northstar_Silver_Transformation.py`
3. `Gold/NB_03_Northstar_Gold_Model.py`

## Important

- Execute in order; later notebooks depend on earlier Delta tables.
- The initial compact dataset counts are the expected baseline.
- The initial Bronze/Silver/Gold examples use overwrite for reproducible classroom rebuilds. Incremental MERGE and idempotent batch processing are taught separately in Day 3 and Day 4.
- These are Python source scripts rather than native Fabric notebook JSON exports. Participants must paste them into notebook cells in the Fabric UI.
