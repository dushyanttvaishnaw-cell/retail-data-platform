# data/

Everything in this folder is **simulated** and is created by the pipeline itself, so it is not committed
(see `.gitignore`), except `sample/`, which holds a few rows of each source so you can see the formats.

| Folder | Created by | What it is |
|---|---|---|
| `generated/drop_1`, `generated/drop_2` | `python -m sources.generator.generate` | source extracts. Drop 1 = Jan 2025 to May 2026, drop 2 = June 2026 plus late-arriving and changed records |
| `generated/manifest.json` | generator | row counts and the count of every deliberately injected data problem |
| `api_store/orders.jsonl` | `python -m sources.publish` | what the simulated sales API serves |
| `landing/<source>/` | `python -m sources.publish` | file drops (CSV, Excel, JSON), like an SFTP landing folder |

The generator is seeded (seed 42), so every run produces byte-identical files.
