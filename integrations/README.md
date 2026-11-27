# Integrations

Connectors and automation for a property-management business stack.

| Script | Description |
|---|---|
| `casavi.py` / `casavi_types.py` | Typed [Casavi](https://www.casavi.de/) API client (property management platform): tasks, units, contacts |
| `db.py` | Database access layer |
| `notion_polling.py` | Scheduled [Notion](https://www.notion.so/) database polling with change detection |
| `notion_webhook.py` | Event-driven Notion webhook receiver |
| `signatures.bun.ts` | End-to-end e-signature flow: [Docuseal](https://docuseal.com/) template → submission → reminder → archive (TypeScript/Bun) |
| `parseable.py` | Log/event ingestion into [Parseable](https://parseable.com) |
| `redis.py` | Redis cache/state operations |
| `grafana.py` | Monitoring utilities |
| `vaultwarden-invite.sh` | Bulk user invitation & confirmation for [Vaultwarden](https://github.com/dani-garcia/vaultwarden) organizations (password supplied via parameter, never committed) |
