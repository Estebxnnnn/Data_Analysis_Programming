# Final delivery — TC-Analog Monitor (Team 4)

| Deliverable | File |
| --- | --- |
| Final report (PDF, IEEE layout; LaTeX source in `report/latex/`) | [`report/group4_final_report.pdf`](report/group4_final_report.pdf) |
| Paper (PDF, IEEE layout, LaTeX; source in `paper/latex/`) | [`paper/group4_final_paper.pdf`](paper/group4_final_paper.pdf) |
| Presentation slides (PowerPoint, with speaker notes; PDF copy) | [`slides/group4_final_slides.pptx`](slides/group4_final_slides.pptx) |
| Poster (PowerPoint, 24 × 36 in; PDF copy) | [`poster/group4_final_poster.pptx`](poster/group4_final_poster.pptx) |

Evidence (`evidence/`), all from 2 December 2026:

| File | Shows |
| --- | --- |
| `ingest_status_20261202.txt` | `ingest.py --mode status`: row counts, watermarks, data health, run history of the idempotency check, matching metrics |
| `sas_sensitivity_20261202.md` | sensitivity of the SAS top five for the two current storms |
| `dashboard_8050_full_page.pdf`, `dashboard_section6.png` | main dashboard reading the database views, including the data-health section |
| `airflow_4dags.png` | the four DAGs and their run history |
| `pgadmin_event.png` | the canonical tables of the database `tcmon` |

How to reproduce everything: see the main [README](../README.md), section *Run the whole system*.
Data model: [`docs/data_dictionary.md`](../docs/data_dictionary.md).
