# MIT805 — MapReduce & Visualization on BACH (Breast Cancer Histology)

Catalog a large histology image dataset on **HDFS** using **Hadoop MapReduce**, then analyze and visualize the results in **Python**.  
This repo includes the MapReduce jobs (Java/Maven) and a Python notebook/script for downstream analysis.

---

## What’s in this repository

- **Job 1 – `ImageMetaJob`**  
  Scans the dataset on HDFS and emits one TSV per file:  
  `path, extension, label, acquisition_type (patch|wsi), bytes, width, height, pages`.

- **Job 2 – `LabelStatsJob`**  
  Aggregates Job-1 output by label (count, average MB, min/max width/height, average pages).

- **Python analysis**  
  Loads the TSVs and produces figures: class counts, average sizes, extension mix, acquisition vs label, dimension scatter, WSI page histogram, correlation heatmap.


