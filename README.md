# Automation Engineering Portfolio

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-Bun-3178C6?logo=typescript&logoColor=white)
![Windmill](https://img.shields.io/badge/Windmill-Automation%20Platform-6E41E2)
![OpenAI](https://img.shields.io/badge/OpenAI-Batch%20%26%20Embeddings-412991?logo=openai&logoColor=white)
![License](https://img.shields.io/badge/Status-Portfolio-blue)

> Production-grade automation workflows: **job-market data pipelines**, **LLM-based enrichment at scale**, and **deep system integrations** — built on the [Windmill](https://www.windmill.dev) orchestration platform.

- [Overview](#overview)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Tech Stack](#tech-stack)
- [Notes](#notes)
- [Deutsche Version](#deutsche-version)

---

## Overview

This repository showcases real-world automation systems I designed and operated:

| Module | What it does | Highlights |
|---|---|---|
| **[job-pipelines/](job-pipelines/)** | Aggregate job postings from multiple sources into a unified, deduplicated dataset | [JobSpy](https://github.com/cullenwatson/JobSpy) (multi-board), [JSearch](https://rapidapi.com/letscrape-6bRBa3QguO5/api/jsearch) & [Techmap](https://rapidapi.com/techmap-io-techmap-io-default/api/techmap) (RapidAPI), [TheirStack](https://theirstack.com/), custom scrapers ([crawl4ai](https://github.com/unclecode/crawl4ai), threaded httpx) |
| **[ai-enrichment/](ai-enrichment/)** | Score, classify and enrich thousands of job postings with LLMs | [OpenAI Batch API](https://platform.openai.com/docs/guides/batch) for 50% cost reduction, embeddings + vector storage, change detection, LinkedIn/website enrichment via [Bright Data](https://brightdata.com), automated outreach via [Resend](https://resend.com) |
| **[integrations/](integrations/)** | Connect a property-management business stack end-to-end | [Casavi](https://www.casavi.de/) API client, [Notion](https://www.notion.so/) sync (polling + webhook), [Docuseal](https://docuseal.com/) e-signature flow, [Redis](https://redis.io)/[PostgreSQL](https://www.postgresql.org/), [Parseable](https://parseable.com) log ingestion, [Grafana](https://grafana.com), [Vaultwarden](https://github.com/dani-garcia/vaultwarden) org automation (Bash) |
| **[media-tools/](media-tools/)** | Content & messaging automation | WhatsApp bot, YouTube processing ([yt-dlp](https://github.com/yt-dlp/yt-dlp)), podcast production pipeline ([AssemblyAI](https://www.assemblyai.com) transcription) |

All workflows run scheduled or webhook-triggered on a self-hosted [Windmill](https://www.windmill.dev) instance — no serverless vendor lock-in, full data control.

## Architecture

```mermaid
flowchart LR
    subgraph SOURCES [Data Sources]
        J1[Job Boards<br/>JobSpy · JSearch<br/>TechMap · TheirStack]
        I1[Business Systems<br/>Casavi · Notion<br/>Docuseal · Vaultwarden]
    end

    subgraph PIPELINE [Ingestion & Processing]
        B[Ingestion &<br/>Deduplication]
        C[OpenAI Batch API<br/>Scoring · Classification]
        E[Embeddings +<br/>Vector Store]
    end

    subgraph STORAGE [Storage & Observability]
        S1[(MinIO / S3)]
        S2[(Redis / SQL)]
        S3[Parseable →<br/>Grafana]
    end

    subgraph OUT [Distribution]
        O1[Email<br/>Resend]
        O2[WhatsApp Bot]
        O3[Push<br/>ntfy]
    end

    J1 --> B
    I1 --> S2
    B --> C
    C --> E
    C --> S1
    B --> S2
    S3 -.-> PIPELINE
    C --> O1 & O2 & O3
```

## Project Structure

```
├── job-pipelines/      # Multi-source job-market ingestion & deduplication
├── ai-enrichment/      # LLM batch processing, embeddings, enrichment, outreach
├── integrations/       # Casavi, Notion, Docuseal, Redis, Parseable, Vaultwarden, Grafana
├── media-tools/        # WhatsApp, YouTube, podcast automation
```

Every script is self-contained with typed function signatures and runs on [Windmill](https://www.windmill.dev) (Python 3.11 / Bun TypeScript). Credentials are referenced through Windmill resources & variables — never hardcoded.

## Tech Stack

| Layer | Technologies |
|---|---|
| Orchestration | [Windmill](https://www.windmill.dev) (self-hosted) |
| Languages | Python 3.11, TypeScript (Bun), Bash |
| AI / LLM | [OpenAI Batch & Embeddings API](https://platform.openai.com/docs/guides/batch), [Anthropic Claude](https://www.anthropic.com/claude), [AssemblyAI](https://www.assemblyai.com) |
| Data | pandas, numpy, PostgreSQL, [libsql](https://github.com/tursodatabase/libsql), SQLAlchemy |
| Storage / Cache | [MinIO](https://min.io) (S3-compatible), Redis, SFTP |
| Scraping | [JobSpy](https://github.com/cullenwatson/JobSpy), [crawl4ai](https://github.com/unclecode/crawl4ai), httpx, feedparser |
| Messaging | [Resend](https://resend.com), WhatsApp API, ntfy |
| Monitoring | Grafana, Parseable |

## Notes

- This is a **sanitized portfolio export**: all secret values, client identifiers and company domains have been replaced with placeholders (`example.com`, `<redacted>`).
- Resource paths like `f/integrations/...` refer to Windmill workspace folders.

---

## Deutsche Version

# Automatisierungs-Engineering Portfolio

> Produktionsreife Automatisierungs-Workflows: **Jobmarktdaten-Pipelines**, **KI-basierte Anreicherung im großen Maßstab** und **tiefgreifende Systemintegrationen** – gebaut auf der Orchestrierungs-Plattform [Windmill](https://www.windmill.dev).

## Überblick

Dieses Repository zeigt praxiserprobte Automatisierungssysteme, die ich entwickelt und betrieben habe:

| Modul | Beschreibung | Highlights |
|---|---|---|
| **[job-pipelines/](job-pipelines/)** | Aggregation von Stellenanzeigen aus mehreren Quellen in einen einheitlichen, deduplizierten Datensatz | [JobSpy](https://github.com/cullenwatson/JobSpy) (Multi-Board), [JSearch](https://rapidapi.com/letscrape-6bRBa3QguO5/api/jsearch) & [Techmap](https://rapidapi.com/techmap-io-techmap-io-default/api/techmap) (RapidAPI), [TheirStack](https://theirstack.com/), eigene Scraper ([crawl4ai](https://github.com/unclecode/crawl4ai), threaded httpx) |
| **[ai-enrichment/](ai-enrichment/)** | Bewertung, Klassifizierung und Anreicherung tausender Stellenanzeigen mit LLMs | [OpenAI Batch API](https://platform.openai.com/docs/guides/batch) für 50 % Kostenersparnis, Embeddings + Vektor-Speicherung, Änderungserkennung, LinkedIn/Website-Anreicherung via [Bright Data](https://brightdata.com), automatisierte Ansprache via [Resend](https://resend.com) |
| **[integrations/](integrations/)** | End-to-End-Anbindung einer Immobilien-Verwaltungs-Software | [Casavi](https://www.casavi.de/)-API-Client, [Notion](https://www.notion.so/)-Synchronisation (Polling + Webhook), [Docuseal](https://docuseal.com/)-E-Signatur-Workflow, [Redis](https://redis.io)/[PostgreSQL](https://www.postgresql.org/), [Parseable](https://parseable.com)-Log-Ingestion, [Grafana](https://grafana.com), [Vaultwarden](https://github.com/dani-garcia/vaultwarden)-Organisations-Automatisierung (Bash) |
| **[media-tools/](media-tools/)** | Content- & Messaging-Automatisierung | WhatsApp-Bot, YouTube-Verarbeitung ([yt-dlp](https://github.com/yt-dlp/yt-dlp)), Podcast-Produktionspipeline ([AssemblyAI](https://www.assemblyai.com)-Transkription) |

Alle Workflows laufen geplant oder per Webhook auf einer self-hosted [Windmill](https://www.windmill.dev)-Instanz – kein Vendor-Lock-in, volle Datenkontrolle.

## Architektur

```mermaid
flowchart LR
    subgraph QUELLEN [Datenquellen]
        J1[Jobbörsen<br/>JobSpy · JSearch<br/>TechMap · TheirStack]
        I1[Geschäftssysteme<br/>Casavi · Notion<br/>Docuseal · Vaultwarden]
    end

    subgraph PIPELINE [Ingestion & Verarbeitung]
        B[Ingestion &<br/>Deduplizierung]
        C[OpenAI Batch API<br/>Scoring · Klassifizierung]
        E[Embeddings +<br/>Vektor-Speicher]
    end

    subgraph SPEICHER [Storage & Observability]
        S1[(MinIO / S3)]
        S2[(Redis / SQL)]
        S3[Parseable →<br/>Grafana]
    end

    subgraph AUSGABE [Verteilung]
        O1[E-Mail<br/>Resend]
        O2[WhatsApp-Bot]
        O3[Push<br/>ntfy]
    end

    J1 --> B
    I1 --> S2
    B --> C
    C --> E
    C --> S1
    B --> S2
    S3 -.-> PIPELINE
    C --> O1 & O2 & O3
```

## Hinweise

- Dies ist ein **bereinigter Portfolio-Export**: Alle Secrets, Kundenkennungen und Firmendomains wurden durch Platzhalter ersetzt (`example.com`, `<redacted>`).
- Ressourcen-Pfade wie `f/integrations/...` verweisen auf Windmill-Workspace-Ordner.
