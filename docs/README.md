# open-message docs

| Language | Entry |
|---|---|
| **English** (default) | [en/README.md](./en/README.md) |
| **中文** | [zh/README.md](./zh/README.md) |

```text
docs/
  README.md          # this page: language picker
  en/                # English (default entry)
    develop/ test/ usage/
  zh/                # Chinese
    develop/ test/ usage/
```

Under each language: `develop/` (development), `test/` (testing), `usage/` (usage). Numbers in filenames are historical labels, not reading order.

| Rule | Note |
|---|---|
| Default entry | English `docs/en/` |
| Chinese | `docs/zh/` at the same relative paths |
| Conflict on design invariants | Prefer Chinese until the EN mirror is updated |
| Sync | Prefer updating both languages in the same PR |

Edit checklist: land under symmetric `zh`/`en` paths → then `develop`/`test`/`usage` → language switch links point at the peer path → do not put process artifacts under `docs/` (see `.gitignore`).
