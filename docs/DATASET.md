# MultiHopRAG dataset

Everything the agent needs lives in `data/`. It is the **MultiHopRAG** benchmark: a news corpus
plus multi-hop questions whose gold answers must be supported by evidence from **2+ different documents**.

| Path | Role | Size |
| --- | --- | --- |
| `data/articles.jsonl` | Corpus, one JSON object per line = one article | 609 lines (6.6 MB) |
| `data/queries.jsonl` | Questions + gold answers + gold evidence | 2,556 lines (4.2 MB) |
| `data/multihoprag/<category>/<dir_name>/article.md` | Same 609 articles as Markdown, one file per article | 609 files |

`articles.jsonl` / `queries.jsonl` are the source of truth for evaluation; the `article.md`
tree is a convenient ingest format for OpenViking (headings, metadata, paragraphs already split).
Both representations were verified to be identical in content.

## Corpus: `data/articles.jsonl`

```json
{"id": "doc-0000", "title": "200+ of the best deals from Amazon's Cyber Monday sale",
 "content": "Table of Contents ...", "source": "Mashable", "author": "",
 "published_at": "2023-11-27 08:45:59", "category": "entertainment",
 "dir_name": "doc-0000_200-of-the-best-deals-from-amazon-s-cyber-monday"}
```

| Field | Type | Notes |
| --- | --- | --- |
| `id` | string | `doc-0000` … `doc-0608`, contiguous, unique |
| `title` | string | Unique across the corpus (safe join key together with `source`) |
| `content` | string | Article body, plain text, paragraphs separated by `\n\n`. 4,770 / 10,340 / 71,034 chars (min / mean / max) |
| `source` | string | Publisher, 49 distinct values (`Sporting News` 101, `TechCrunch` 97, `The Verge` 45, `Polygon` 44, …) |
| `author` | string | May be empty (68 articles) |
| `published_at` | string | `YYYY-MM-DD HH:MM:SS`, range 2023-09-26 … 2023-12-25 |
| `category` | string | One of the 6 topic folders (see below) |
| `dir_name` | string | `{id}_{slugified title}` — the folder name under `data/multihoprag/<category>/` |

Category distribution: `sports` 211, `technology` 172, `entertainment` 114, `business` 81,
`science` 21, `health` 10.

## Markdown mirror: `data/multihoprag/`

```
data/multihoprag/<category>/<dir_name>/article.md
```

Exact layout (one heading, one metadata line, then the body):

```markdown
# <title>

*<source> | <author> | <published_at> | <category>*

<content, paragraphs separated by blank lines>
```

If `author` is empty the field is **omitted** from the metadata line:
`*Mashable | 2023-11-27 08:45:59 | entertainment*`. The document id is **not** inside the file —
it is the `doc-XXXX` prefix of the directory name.

## Questions and gold answers: `data/queries.jsonl`

```json
{"qid": "q-0000",
 "query": "Who is the individual associated with the cryptocurrency industry facing a criminal trial ...?",
 "answer": "Sam Bankman-Fried",
 "question_type": "inference_query",
 "evidence_list": [
   {"author": "Elizabeth Lopatto", "category": "technology",
    "fact": "Before his fall, Bankman-Fried made himself out to be the Good Boy of crypto — ...",
    "published_at": "2023-09-28 12:00:00", "source": "The Verge",
    "title": "The FTX trial is bigger than Sam Bankman-Fried",
    "url": "https://www.theverge.com/2023/9/28/23893269/ftx-bankman-fried-trial-evidence-crypto"},
   ... ]}
```

| Field | Type | Notes |
| --- | --- | --- |
| `qid` | string | `q-0000` … `q-2555`, unique |
| `query` | string | Natural-language multi-hop question |
| `answer` | string | **Gold answer** (short form) |
| `question_type` | string | `comparison_query`, `inference_query`, `temporal_query`, `null_query` |
| `evidence_list` | list | **Gold evidence**, one object per supporting fact |

| `question_type` | Count | Evidence items per question |
| --- | --- | --- |
| `comparison_query` | 856 | 2–3 |
| `inference_query` | 816 | 2–4 |
| `temporal_query` | 583 | 2–3 |
| `null_query` | 301 | 0 (unanswerable) |
| **total** | **2,556** | 6,084 evidence facts overall |

Every answerable question needs evidence from **2–4 distinct documents** — never just one.

## Where the gold answers are

There are **two levels of gold data**, both only in `queries.jsonl`:

1. **`answer` — the gold answer string.** Very short: max 48 chars, only 108 distinct values.
   It is what an evaluator compares against the agent's final output.
   - `comparison_query` / `temporal_query` answers are mostly polarity words: `Yes` 782 vs
     `no`/`No` 561, plus `True`, `Agree`, `Consistent`, … (casing is inconsistent).
   - `inference_query` answers are entities: `Sam Bankman-Fried` 271, `Google` 211, `Sam Altman` 56, …
   - `null_query` answers are always exactly `Insufficient information.` (the agent must abstain).
2. **`evidence_list[].fact` — gold supporting spans.** One verbatim sentence/phrase per item,
   65–538 chars (mean 165). They are the retrieval targets for recall/precision metrics.

`evidence_list` element schema:

| Field | Type | Notes |
| --- | --- | --- |
| `fact` | string | Gold span copied from the document's `content` |
| `title` | string | Title of the supporting document |
| `source` | string | Publisher of the supporting document |
| `url` | string | Article URL — **609 unique values, 1:1 with documents** |
| `author` | string | Author of the supporting document |
| `published_at` | string | Publication timestamp of the supporting document |
| `category` | string | Topic of the supporting document |

## Joining evidence back to documents

`evidence_list` carries **no `doc-id`**, and `articles.jsonl` carries **no `url`**. The mapping is
exact either way:

- `url` → document: 609 unique URLs for 609 documents; each URL maps to exactly one
  `(source, title)` pair — build the lookup from the evidence itself.
- `(source, title)` → `id`: titles are unique, so this pair is a safe key.

Normalize titles with `unicodedata.normalize("NFKC", s)` + whitespace collapsing before matching:
29 evidence items carry a non-breaking space (`\xa0`) in `title`, and 16 of them fail a raw string
comparison against the corpus (2 documents are affected). After normalization all 609 documents
resolve, and all 6,084 / 6,084 facts become exact substrings of their document's `content`
(6,068 before normalization).

## Notes for building and evaluating the agent

- **Multi-hop is real.** Every answerable question needs 2–4 distinct documents, and 168 questions
  also quote two facts from the **same** document. A single retrieval call is not enough — the agent
  must retrieve, then follow up.
- **`null_query` = abstain.** 301 questions (12%) have an empty `evidence_list`; the only correct
  answer is `Insufficient information.`. Reward abstention instead of hallucination.
- **Answers are not substrings of the evidence.** 1,456 of 2,255 answerable questions have an
  `answer` that does not literally appear in any `fact` (it is inferred, e.g. a name assembled from
  several sentences). Use normalized exact match / LLM-as-judge, not `answer in fact`.
- **Normalize before comparing.** Casing is inconsistent (`Yes` vs `yes`, `No` vs `no`), and
  comparison/temporal answers also use `True`, `Agree`, `Consistent`. Map to a polarity label
  (`yes` / `no`) before scoring.
- **Long documents.** Up to 71k chars per article, while gold facts are sentence-level — chunk with
  paragraph or sentence boundaries so retrieved units can be matched against `fact`.
- **No official split.** The dataset ships a single question set (2,556 items); carve out your own
  dev/test split and keep it fixed for comparability.
- **Category is metadata, not a filter.** Evidence `category` is the topic of the supporting
  document, and 711 questions draw evidence from more than one category — never restrict retrieval
  to a single one.
