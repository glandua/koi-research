# YouTube Claims Extraction Pipeline — Spec v0.1

> **Status:** Draft spec for the "Claims Engine Terminal Dogfooding" demo
> **Branch:** `claude/youtube-claims-extraction-LYUBq`
> **Audience:** RND PBC engineering, Regen Knowledge Commons contributors
> **Related infra:** `regen-claims-cli`, `regen-claims-mcp`, `koi-processor`, `regen-koi-mcp`, existing `youtube-sensor` in KOI pipeline
> **Related docs:**
> - Claims Engine Terminal Dogfooding Execution Plan (Notion)
> - RegenOS Overview v0.1 (Notion)
> - RegenOS Knowledge Artifact Registry v0.1 — IRI/URL/RID Map (Notion)
> - `docs/KOI_MASTER_IMPLEMENTATION_GUIDE.md`
> - `docs/KOI_STORAGE_ARCHITECTURE.md`
> - `docs/http-config-architecture-v2.md`
> - `ontologies/regen-unified-ontology.ttl` (existing `Claim` / `Evidence` / `Attest`)

---

## 1. Purpose

Turn any YouTube video into a set of well-named, interlinked claim pages with
transcript-anchored evidence, product-surface tags, and a promotion path that
ends in an on-ledger attestation. Reuse the existing Claims Engine (CLI + MCP)
as the write surface, KOI as the storage substrate, and Gemini Flash for the
one LLM step that isn't deterministic.

Two user stories drive the design:

- **US1 (Gregory / internal):** Executive flags a video (e.g.
  `https://youtu.be/8Ppw8254nLI`), picks a profile, and gets:
  a personal-repo markdown workspace of concepts + claims + open questions;
  a promotion path into the KOI Notion repo; ledger anchoring on promote.
- **US2 (Community member / journalism):** Same pipeline, `journalism-truth-review`
  profile, targets current-events sensemaking with bias tagging and evidence chains,
  outputs into the community member's own repo/workspace, escalates surviving
  claims into the shared knowledge commons.

---

## 2. Non-goals (v0.1)

- No live-stream ingestion.
- No channel/playlist ingestion in v1 (defer to v1.1 via `--playlist`).
- No fine-tuning, no bespoke embedding models — use existing BGE (KOI) + Gemini Flash.
- No new backend service — everything wires through `regen-claims-cli`, KOI event
  bus, and existing MCP surfaces.
- Not a replacement for the `youtube-sensor`; this is the *human-driven, per-video*
  path that hands off to the sensor once a claim survives promotion.

---

## 3. Architecture

Deterministic wherever possible; LLM only for extraction + judging.

```
                       ┌────────────────────────────────────────────┐
                       │ 1. TRIGGER (CLI or Skill)                  │
                       │   regen-claims ingest-youtube <url>        │
                       │     --profile llm-research                 │
                       │     --workspace ~/gregory-koi              │
                       └───────────────┬────────────────────────────┘
                                       │
                                       ▼
        ┌──────────────────────────────────────────────────────────────┐
        │ 2. FETCH  (deterministic)                                    │
        │   yt-dlp --write-auto-sub --sub-format json3                 │
        │   → captions JSON  (fallback: yt-dlp audio + local Whisper)  │
        │   Emit CAT receipt(fetch)                                    │
        └──────────────────────────┬───────────────────────────────────┘
                                   │
                                   ▼
        ┌──────────────────────────────────────────────────────────────┐
        │ 3. NORMALIZE  (deterministic)                                │
        │   - Mint orn:youtube.video:<id>                              │
        │   - Speaker canonicalization → orn:youtube.speaker:<id>      │
        │   - Chunk by semantic boundaries (ontology_informed_chunker) │
        │   - Compute CIDs; write koi_memories row                     │
        │   Emit CAT receipt(normalize)                                │
        └──────────────────────────┬───────────────────────────────────┘
                                   │
                                   ▼
        ┌──────────────────────────────────────────────────────────────┐
        │ 4. EXTRACT  (LLM — Gemini Flash, map-reduce)                 │
        │   Per chunk: profile-driven extraction → claim candidates    │
        │   Reduce: dedupe + link claims across chunks                 │
        │   Mint orn:youtube.claim:<video-id>/<chunk-idx>/<n>          │
        │   Emit CAT receipt(extract) — includes prompt + model + $    │
        └──────────────────────────┬───────────────────────────────────┘
                                   │
                                   ▼
        ┌──────────────────────────────────────────────────────────────┐
        │ 5. TAG  (deterministic + light LLM)                          │
        │   RegenOS Knowledge Artifact Registry SPARQL                 │
        │     exact-match on entities                                  │
        │     BGE nearest for surface tags                             │
        │     LLM-as-judge only for ambiguous surface routing          │
        │   Emit CAT receipt(tag)                                      │
        └──────────────────────────┬───────────────────────────────────┘
                                   │
                                   ▼
        ┌──────────────────────────────────────────────────────────────┐
        │ 6. WRITE  (deterministic)                                    │
        │   Markdown pages into <workspace>:                           │
        │     videos/<video-id>.md         (source-of-record)          │
        │     claims/<claim-id>.md         (one per claim)             │
        │     concepts/<concept>.md        (linked)                    │
        │     open-questions/<question>.md                             │
        │   Git-track the workspace; wiki-style [[links]] between pages│
        │   Emit CAT receipt(write)                                    │
        └──────────────────────────┬───────────────────────────────────┘
                                   │
                                   ▼
        ┌──────────────────────────────────────────────────────────────┐
        │ 7. JUDGE  (LLM — Gemini Flash, one call per claim)           │
        │   Score each claim on {evidentialSupport, novelty,           │
        │     surfaceRelevance, riskOfBias}                            │
        │   Attach score + rationale; suggest promote/hold/discard     │
        │   Emit CAT receipt(judge)                                    │
        └──────────────────────────┬───────────────────────────────────┘
                                   │
                                   ▼
        ┌──────────────────────────────────────────────────────────────┐
        │ 8. HUMAN GATE  (CLI-driven, cheap)                           │
        │   regen-claims list --workspace ~/gregory-koi                │
        │   regen-claims promote <claim-id>                            │
        │     → writes into Notion KOI repo                            │
        │     → triggers regen-claims attest + anchor                  │
        │     → emits KOI NEW event so youtube-sensor picks it up      │
        │   Escalation-only tokens; nothing spent on rejected claims   │
        └──────────────────────────────────────────────────────────────┘
```

**Cost distribution (target ≤ $0.10 / video, 45-min LLM research video):**

| Stage       | LLM? | Approx cost |
|-------------|------|-------------|
| 2 fetch     | No   | $0          |
| 3 normalize | No   | $0          |
| 4 extract   | Yes  | ≤ $0.06     |
| 5 tag       | Mostly no | ≤ $0.01 |
| 6 write     | No   | $0          |
| 7 judge     | Yes  | ≤ $0.03     |
| 8 human gate + promote | No | $0 |

Whisper fallback adds compute (local) but zero token cost.

---

## 4. Claim schema

Neutral superclass so the same engine drives ecological *and* journalism.

```turtle
@prefix koi:  <https://koi.regen.network/ontology#> .
@prefix regx: <https://regen.network/ontology/claims#> .
@prefix regj: <https://regen.network/ontology/journalism#> .

koi:Claim a owl:Class ;
    rdfs:comment "A structured, evidence-linked assertion extractable from any KOI-ingested content." ;
    :hasField koi:text, koi:speaker, koi:source, koi:evidence,
              koi:confidence, koi:domainTags, koi:productSurfaceTags,
              koi:catReceipt .

regx:Claim   rdfs:subClassOf koi:Claim .   # existing ecological claim
regj:Claim   rdfs:subClassOf koi:Claim .   # new: journalism / current-events
```

**Minimal JSON representation** (persisted per claim page and in `koi_memories.content`):

```json
{
  "rid": "orn:youtube.claim:8Ppw8254nLI/c07/3",
  "type": "koi:Claim",
  "specializations": ["regx:Claim"],
  "text": "Reinforcement learning from verifiable rewards outperforms RLHF on math benchmarks.",
  "speaker": "orn:youtube.speaker:demis-hassabis",
  "source": {
    "video_rid": "orn:youtube.video:8Ppw8254nLI",
    "timestamp_range": [{"start": 512.4, "end": 548.9}]
  },
  "evidence": [
    {"kind": "transcript", "rid": "orn:youtube.chunk:8Ppw8254nLI/c07"},
    {"kind": "external",   "url": "https://arxiv.org/abs/..."}
  ],
  "confidence": 0.78,
  "domain_tags": ["reasoning", "rlhf", "reward-modeling"],
  "product_surface_tags": ["regenos:eval-framework", "regenos:agent-training"],
  "judge": {
    "score": 0.72,
    "recommendation": "promote",
    "rationale_rid": "orn:regen-claims.judge:8Ppw8254nLI/c07/3"
  },
  "cat_receipt_chain": ["cat:fetch:...", "cat:normalize:...", "cat:extract:...", "cat:judge:..."]
}
```

---

## 5. RID types (add to `rid-lib`)

| RID                                                | Purpose                              |
|----------------------------------------------------|--------------------------------------|
| `orn:youtube.video:<video-id>`                     | The video itself                     |
| `orn:youtube.speaker:<canonical-slug>`             | Canonicalized speaker identity       |
| `orn:youtube.chunk:<video-id>/<chunk-idx>`         | A semantic chunk of the transcript   |
| `orn:youtube.claim:<video-id>/<chunk-idx>/<n>`     | An extracted claim                   |
| `orn:regen-claims.judge:<claim-rid-suffix>`        | A judge verdict + rationale          |

`video-id` is the 11-char YouTube ID; `<canonical-slug>` is `first-last` lowercased,
with a per-workspace `speakers.json` disambiguation file for collisions.

---

## 6. Extraction profiles

Profiles live in `extractors/profiles/*.yaml`. A profile is a versioned contract:
what to extract, which ontology specialization to attach, which output pages to
produce, and which judge prompts to use.

**Skeleton:**

```yaml
# extractors/profiles/llm-research.yaml
profile:
  name: llm-research
  version: 0.1.0
  ontology_specialization: regx:Claim   # or regj:Claim, or bare koi:Claim
  extraction:
    claim_types: [technical, empirical, opinion, prediction, methodological]
    system_prompt: |
      You are extracting research claims from an LLM-research talk transcript.
      Prefer claims that are:
      - testable / falsifiable,
      - specific to a method, benchmark, or model class,
      - accompanied by an on-screen citation or a named study.
      Return JSON matching the koi:Claim schema.
    max_claims_per_chunk: 5
  output_pages:
    - videos/{video_id}.md
    - claims/{claim_id}.md
    - concepts/{concept_slug}.md
    - open-questions/{question_slug}.md
  judge:
    dimensions: [evidentialSupport, novelty, surfaceRelevance, riskOfBias]
    threshold_promote: 0.65
    threshold_hold:    0.40
  surface_tagging:
    registry: regenos:knowledge-artifact-registry
    fallback: llm_ambiguous_only
```

Two more profiles ship in v0.1: `regen-strategy.yaml` (ecological + RND PBC surfaces)
and `journalism-truth-review.yaml` (bias tagging + source-reliability grading, uses
`regj:Claim`).

Per-run override:

```bash
regen-claims ingest-youtube <url> --profile llm-research \
    --override 'judge.threshold_promote=0.75' \
    --workspace ~/gregory-koi
```

---

## 7. CLI surface

New subcommand set under existing `regen-claims`. All commands write CAT receipts;
none require sign-in for read paths; `promote` / `anchor` require auth.

```
regen-claims ingest-youtube <url>            # stages 2-7
    [--profile <name>]                       #   default: llm-research
    [--workspace <path>]                     #   default: $REGEN_CLAIMS_WORKSPACE
    [--fallback-whisper]                     #   force audio path
    [--dry-run]                              #   skip Notion/ledger writes
    [--max-cost-usd <n>]                     #   hard ceiling; abort if exceeded

regen-claims list --workspace <path>         # extracted-but-not-promoted claims
    [--recommendation promote|hold|discard]
    [--profile <name>]

regen-claims promote <claim-rid>             # stage 8: personal → Notion KOI
    [--auto-anchor]                          #   also stage 9

regen-claims anchor <claim-rid>              # stage 9: on-ledger attestation
```

**Skill trigger** (`~/.claude/skills/regen-claims/SKILL.md`): the existing skill
picks up "youtube", "video", "claim", "extract" and dispatches to
`ingest-youtube`. Zero upfront context cost.

**MCP mirror**: `regen-claims-mcp` gets one thin tool `ingest_youtube` that
forwards to the CLI over the shared `~/.koi-auth.json` — same behavior, different
surface.

---

## 8. Storage & data flow

Consistent with `docs/KOI_STORAGE_ARCHITECTURE.md`:

| Where                         | What is written                              | When       |
|-------------------------------|----------------------------------------------|------------|
| Personal workspace (git)      | markdown pages, `speakers.json`, receipts    | Every run  |
| `koi_memories`                | video row + one row per chunk                | On extract |
| `koi_embeddings`              | BGE embeddings per chunk (via BGE server)    | On extract |
| `transformation_receipts`     | CAT receipt per stage, chained by hash       | Every stage|
| Jena Fuseki `koi` dataset     | `koi:Claim` + `regx:Claim` reified statements| On promote |
| Notion KOI repo               | promoted claim pages, back-linked            | On promote |
| Regen ledger                  | anchor tx for the claim CID + judge CID      | On anchor  |

The personal workspace is the *source of record* for the pre-promotion trail —
git makes it replayable and diff-able at zero cost.

---

## 9. RegenOS surface tagging

Two-stage tag pipeline, cheap by default:

1. **Exact-match** the RegenOS Knowledge Artifact Registry (SPARQL against the
   canonical IRI/URL/RID map). Any hit → surface tag attached.
2. **Nearest-BGE** the claim text against surface descriptions cached from the
   registry. Top-3 with cosine ≥ 0.72 attached.
3. **LLM-as-judge** only when steps 1–2 produce zero results *and* profile
   requires a surface tag. Uses the same Gemini Flash call as the judge stage
   (folded into one round-trip).

Cache the registry snapshot per session (single SPARQL call at pipeline start),
not per claim.

---

## 10. Promotion & anchoring semantics

- **Promote** (`personal → Notion KOI`):
  moves the claim page + its evidence chunks into the shared workspace,
  writes a Notion page via Notion API, emits a KOI `NEW` event so
  `youtube-sensor` and Event Bridge v2 pick it up on the next cycle.
- **Attest** (`regen-claims attest`): creates an attestation record with the
  attester's `@regen.network` identity — records into `claim_state_log`.
- **Anchor** (`regen-claims anchor`): submits an on-ledger tx binding the
  claim CID + the judge CID + attester DID. Anchoring on ledger is
  *idempotent* on the claim CID; re-anchoring produces a nop and a warning.

Promotion is the human's decision. Attestation and anchoring bundle behind
`--auto-anchor` for the common case, but the CLI always prints the exact tx
before submission unless `--yes` is passed.

---

## 11. Acceptance criteria — dogfood demo

The branch ships when a fresh session can:

1. `regen-claims ingest-youtube https://youtu.be/8Ppw8254nLI --profile llm-research --workspace ~/gregory-koi` runs end-to-end at ≤ $0.10 total LLM spend.
2. At least 8 well-formed `koi:Claim` records are written to `claims/`, each with:
   transcript-anchored timestamps, ≥ 1 evidence entry, ≥ 1 domain tag,
   ≥ 1 RegenOS product surface tag, a judge score.
3. `regen-claims list --recommendation promote` prints the promotable subset.
4. `regen-claims promote <claim-rid> --auto-anchor` produces:
   a Notion page in the KOI repo,
   a `koi_memories` row visible to `regen-koi-mcp search`,
   an on-ledger anchor tx.
5. The full run is replayable from CAT receipts alone (delete the workspace,
   re-run with `--from-receipts`, get the same output).
6. The `journalism-truth-review` profile runs on a chosen current-events video
   and produces `regj:Claim` records that pass criteria 2–4 into the community
   member's workspace.

---

## 12. Reference implementation stub

A minimal Python module in `extractors/youtube_claims/` will land alongside
this spec, containing:

```
extractors/youtube_claims/
    __init__.py
    fetch.py          # yt-dlp / whisper fallback + CAT receipt
    normalize.py      # chunking + RID minting
    extract.py        # profile-driven Gemini Flash call
    tag.py            # surface tagging against RegenOS registry
    write.py          # markdown emitters, [[link]] resolver
    judge.py          # LLM-as-judge scoring
    receipts.py       # CAT receipt chain helpers
profiles/
    llm-research.yaml
    regen-strategy.yaml
    journalism-truth-review.yaml
```

The stub encodes the interface but not the full logic; production behavior
lands in `regen-claims-cli`. This keeps `koi-research` in its role as the
research + spec repo per its current README.

---

## 13. Open questions (park until after demo)

- Speaker canonicalization across videos (v1 uses a per-workspace `speakers.json`;
  a shared registry belongs in KOI once we know the shape).
- Verbatim-quote extraction for journalism profile — do we surface the raw quote
  or the paraphrase? Both, with `koi:verbatim` boolean, but the UX story is TBD.
- Multi-video claim clustering (same claim across two talks) — deferred; would
  live in the KOI processor, not the ingest pipeline.
- Rate limiting on the ledger anchor (batch by day vs anchor-on-promote) —
  currently anchor-on-promote; revisit after first month of usage.

---

## 14. Locked defaults (from spec review, 2026-07-18)

| # | Decision                                                         |
|---|------------------------------------------------------------------|
| 1 | Single URL v1, captions-first fetch, Whisper fallback            |
| 2 | Standalone CLI-driven pipeline that emits KOI events on promote  |
| 3 | Neutral `koi:Claim` superclass; ecological + journalism subclass |
| 4 | YAML profiles in `extractors/profiles/`                         |
| 5 | Hybrid promotion: LLM judge → human CLI approve → auto-anchor    |
| 6 | Gemini Flash, ≤ $0.10 / video hard cap                           |
| 7 | RegenOS surface tagging via SPARQL + BGE + LLM-only-if-ambiguous |
| 8 | CLI is single fan-out (personal repo → Notion → web)             |
| 9 | This branch: spec + module stub; full impl in `regen-claims-cli` |
