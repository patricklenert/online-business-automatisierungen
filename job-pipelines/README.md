# Job Pipelines

Multi-source ingestion of job-market data into a unified, deduplicated dataset.

| Script | Source | Description |
|---|---|---|
| `jobspy.py` | [JobSpy](https://github.com/cullenwatson/JobSpy) | Aggregates LinkedIn, Indeed, Glassdoor & ZipRecruiter postings with configurable filters (search term, location, hours-old, results) |
| `jsearch.py` | [JSearch API](https://rapidapi.com/letscrape-6bRBa3QguO5/api/jsearch) | Google-Jobs-based search via RapidAPI |
| `techmap.py` | [Techmap API](https://rapidapi.com/techmap-io-techmap-io-default/api/techmap) | Historical job-posting database with country filtering |
| `theirstack.py` | [TheirStack](https://theirstack.com/) | Job postings filtered by tech stack detection |
| `fantastic_jobs.py` | [Daily International Job Postings](https://rapidapi.com) | Curated international job feed |
| `jobdatabase.py` | Custom API | Retrieval of previously processed postings |
| `scraping.py` | Various | Generic web scraping with [crawl4ai](https://github.com/unclecode/crawl4ai) |
| `httpx.sh` | — | Parallel URL fetching with configurable concurrency |

All pipelines write normalized records downstream for AI enrichment (see [`../ai-enrichment/`](../ai-enrichment/)).
