# REST API

| Route | What it returns |
|---|---|
| `GET /` | The dashboard |
| `POST /chat` | `{"message": "…"}` → an answer plus the 0–5 articles it cites |
| `GET /articles` | Indexed articles, newest first. Query parameters: `limit`, `offset`, `source`, `q` (search) |
| `GET /sources` | Publishers and how many articles each has |
| `GET /health` | Article and source counts, and `last_indexed_at` |

Interactive docs are at http://localhost:8000/docs.

