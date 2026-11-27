# AI Enrichment

LLM-based scoring, classification and enrichment of job postings at scale.

| Script | Description |
|---|---|
| `submit_batches.py` / `check_batches.py` | [OpenAI Batch API](https://platform.openai.com/docs/guides/batch) submission and result polling — 50% cost reduction vs. synchronous calls |
| `batch_enrichment.py` / `batch_failed.py` | Batch orchestration and failed-request recovery |
| `jobspy_ai.py`, `jsearch_ai.py`, `techmap_ai.py`, `theirstack_ai.py` | Source-specific LLM scoring prompts (opportunity classification) |
| `embedding.py` / `store_embeddings.py` | Text embedding generation and vector storage for semantic deduplication & search |
| `enrichment.py` | Company enrichment: LinkedIn presence, website detection, headcount signals |
| `brightdata.py` | [Bright Data](https://brightdata.com) integration for web data at scale |
| `company_news.py` / `company_news_trigger.py` | Automated company-news monitoring and event-driven triggers |
| `job-change.py` | Change detection on monitored job boards with alerting |
| `email.py` | Automated outreach via [Resend](https://resend.com) |
