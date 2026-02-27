# Local KOI Implementation with Librarian Agents for Regen Network Federation

> **Origin**: Proposal for running KOI locally (with or without Obsidian) and federating knowledge into the Regen Network KOI via librarian agents.
>
> **Status**: Proposal / Architecture Design
>
> **Related**: [Networked Knowledge Agents via KOI](./networked-knowledge-agents-via-koi.md), KOI-net protocol, regen-koi-mcp

---

## Executive Summary

This proposal describes how individuals and organizations can run their own **local KOI instance** — a personal or team knowledge graph — and then federate selected knowledge into the Regen Network KOI through **librarian agents**. The architecture supports two deployment paths:

1. **With Obsidian** — Using Obsidian as the primary knowledge authoring environment, with a local KOI pipeline that extracts RDF triples and manages federation
2. **Without Obsidian** — Using any markdown/file-based knowledge system, a local SQLite/PostgreSQL store, or direct API ingestion

Librarian agents act as the **curatorial bridge** between local knowledge and the shared network — selecting, transforming, annotating, and publishing knowledge objects according to both personal intent and network norms.

---

## Part 1: Local KOI Architecture

### Core Principle

A local KOI instance is a **personal KOI-net node** that:
- Maintains a local RID cache and knowledge graph
- Runs as a partial or full KOI-net node
- Can operate fully offline (sovereign mode)
- Selectively federates to the Regen KOI network when connected

### 1A: With Obsidian

Obsidian is a natural fit because it already provides:
- A local-first, file-based knowledge system (markdown files on disk)
- A graph view of note connections (links, backlinks, tags)
- A plugin ecosystem for extensibility
- Community practices around structured knowledge (Zettelkasten, MOCs, etc.)

#### Architecture

```
┌─────────────────────────────────────────────────────────┐
│                 LOCAL SYSTEM (Your Machine)              │
│                                                         │
│  ┌──────────────────────────────────────────────────┐   │
│  │              OBSIDIAN VAULT                       │   │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────────────┐ │   │
│  │  │ Notes    │ │ MOCs     │ │ Daily Notes      │ │   │
│  │  │ (*.md)   │ │ (maps)   │ │ (journals)       │ │   │
│  │  └──────────┘ └──────────┘ └──────────────────┘ │   │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────────────┐ │   │
│  │  │ Tags     │ │ Links    │ │ YAML Frontmatter │ │   │
│  │  │ (#topic) │ │ [[wiki]] │ │ (metadata)       │ │   │
│  │  └──────────┘ └──────────┘ └──────────────────┘ │   │
│  └──────────────────────┬───────────────────────────┘   │
│                         │                               │
│              File system watcher                        │
│              (inotify / fswatch / chokidar)             │
│                         │                               │
│                         ▼                               │
│  ┌──────────────────────────────────────────────────┐   │
│  │          LOCAL KOI SENSOR (Obsidian Sensor)       │   │
│  │                                                    │   │
│  │  • Watches vault directory for changes             │   │
│  │  • Parses markdown + YAML frontmatter              │   │
│  │  • Extracts wikilinks → relationships              │   │
│  │  • Extracts tags → topic classifications           │   │
│  │  • Generates RIDs: orn:local.note:<vault>/<path>   │   │
│  │  • Generates CIDs from content hash                │   │
│  │  • Emits NEW/UPDATE/FORGET events                  │   │
│  └──────────────────────┬───────────────────────────┘   │
│                         │                               │
│                         ▼                               │
│  ┌──────────────────────────────────────────────────┐   │
│  │          LOCAL KOI NODE (Partial or Full)          │   │
│  │                                                    │   │
│  │  ┌────────────────┐    ┌────────────────────────┐ │   │
│  │  │  RID Cache     │    │  Knowledge Handlers    │ │   │
│  │  │  (.rid_cache/) │    │  • Entity extraction   │ │   │
│  │  │                │    │  • Triple generation   │ │   │
│  │  │  • Notes       │    │  • Link resolution     │ │   │
│  │  │  • Entities    │    │  • Tag → category map  │ │   │
│  │  │  • Relations   │    └────────────────────────┘ │   │
│  │  └────────────────┘                               │   │
│  │                                                    │   │
│  │  ┌────────────────┐    ┌────────────────────────┐ │   │
│  │  │  Local Store   │    │  Embeddings (optional) │ │   │
│  │  │  SQLite or     │    │  Local model or API    │ │   │
│  │  │  PostgreSQL    │    │  (ollama / OpenAI)     │ │   │
│  │  └────────────────┘    └────────────────────────┘ │   │
│  └──────────────────────┬───────────────────────────┘   │
│                         │                               │
│                         ▼                               │
│  ┌──────────────────────────────────────────────────┐   │
│  │          LIBRARIAN AGENT (Federation Bridge)       │   │
│  │                                                    │   │
│  │  Selects, transforms, and publishes knowledge      │   │
│  │  objects to the Regen KOI network                  │   │
│  │  (see Part 2 below)                                │   │
│  └──────────────────────────────────────────────────┘   │
│                                                         │
└─────────────────────────────────────────────────────────┘
         │
         │ KOI-net protocol (signed envelopes)
         ▼
┌─────────────────────────────────────────────────────────┐
│            REGEN NETWORK KOI (Remote)                    │
│                                                          │
│  Coordinator → Fuseki (165k triples) → MCP Server       │
└─────────────────────────────────────────────────────────┘
```

#### Obsidian Sensor Implementation

The Obsidian sensor is the key integration point. It translates Obsidian's native structures into KOI knowledge objects:

```python
# obsidian_sensor.py — watches an Obsidian vault and emits KOI events

import hashlib
import yaml
import re
from pathlib import Path
from datetime import datetime, timezone
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

class ObsidianSensor(FileSystemEventHandler):
    """
    Watches an Obsidian vault directory and emits KOI events
    when notes are created, modified, or deleted.
    """

    def __init__(self, vault_path: str, node_name: str = "local"):
        self.vault_path = Path(vault_path)
        self.node_name = node_name
        self.known_rids = {}  # path -> (rid, cid)

    def path_to_rid(self, path: Path) -> str:
        """Convert file path to a stable RID."""
        relative = path.relative_to(self.vault_path)
        # Normalize: lowercase, replace spaces with hyphens
        normalized = str(relative).lower().replace(" ", "-")
        return f"orn:local.note:{self.node_name}/{normalized}"

    def content_to_cid(self, content: str) -> str:
        """Generate content identifier from file content."""
        return f"cid:{hashlib.sha256(content.encode()).hexdigest()}"

    def parse_note(self, path: Path) -> dict:
        """Parse an Obsidian markdown note into structured data."""
        content = path.read_text(encoding="utf-8")

        # Extract YAML frontmatter
        frontmatter = {}
        if content.startswith("---"):
            parts = content.split("---", 2)
            if len(parts) >= 3:
                frontmatter = yaml.safe_load(parts[1]) or {}
                body = parts[2].strip()
            else:
                body = content
        else:
            body = content

        # Extract wikilinks → relationships
        wikilinks = re.findall(r'\[\[([^\]|]+)(?:\|[^\]]+)?\]\]', body)

        # Extract tags → topics
        tags = re.findall(r'#([a-zA-Z0-9_/-]+)', body)
        tags.extend(frontmatter.get("tags", []))

        return {
            "frontmatter": frontmatter,
            "body": body,
            "wikilinks": wikilinks,
            "tags": list(set(tags)),
            "title": frontmatter.get("title", path.stem),
        }

    def note_to_bundle_contents(self, path: Path) -> dict:
        """Convert a parsed note into KOI bundle contents."""
        parsed = self.parse_note(path)
        rid = self.path_to_rid(path)

        return {
            "rid": rid,
            "title": parsed["title"],
            "content": parsed["body"],
            "tags": parsed["tags"],
            "links": [
                {
                    "target_name": link,
                    "relationship": "references"
                }
                for link in parsed["wikilinks"]
            ],
            "frontmatter": parsed["frontmatter"],
            "source": {
                "type": "obsidian_vault",
                "vault": self.node_name,
                "path": str(path.relative_to(self.vault_path)),
            },
            "federation": parsed["frontmatter"].get("federation", {})
            # federation.publish: true/false
            # federation.visibility: public/protected/private
            # federation.topics: [list of regen topics]
        }

    def on_created(self, event):
        if event.src_path.endswith(".md"):
            path = Path(event.src_path)
            rid = self.path_to_rid(path)
            cid = self.content_to_cid(path.read_text())
            self.known_rids[str(path)] = (rid, cid)
            # Emit NEW event to local KOI node
            self._emit_event("NEW", rid, path)

    def on_modified(self, event):
        if event.src_path.endswith(".md"):
            path = Path(event.src_path)
            rid = self.path_to_rid(path)
            new_cid = self.content_to_cid(path.read_text())
            old_cid = self.known_rids.get(str(path), (None, None))[1]
            if new_cid != old_cid:
                self.known_rids[str(path)] = (rid, new_cid)
                # Emit UPDATE event to local KOI node
                self._emit_event("UPDATE", rid, path)

    def on_deleted(self, event):
        if event.src_path.endswith(".md"):
            path = Path(event.src_path)
            rid = self.path_to_rid(path)
            self.known_rids.pop(str(path), None)
            # Emit FORGET event to local KOI node
            self._emit_event("FORGET", rid, path)

    def _emit_event(self, event_type: str, rid: str, path: Path):
        """Emit a KOI event to the local node's processor."""
        # This would call node.processor.handle(...)
        # with the appropriate event, bundle, and source
        pass
```

#### Obsidian Frontmatter Convention for Federation

Users control what gets federated through YAML frontmatter in their notes:

```yaml
---
title: Biochar Application Rates for Degraded Grasslands
tags:
  - soil-carbon
  - biochar
  - regenerative-agriculture
federation:
  publish: true                    # Opt-in to federation
  visibility: public               # public | protected | private
  topics:                          # Map to Regen canonical categories
    - eco_credit
    - collaboration
  summary: >
    Field trial results showing optimal biochar application
    rates for carbon sequestration in degraded grassland soils.
  evidence:                        # Optional: link to source data
    - type: dataset
      url: https://example.com/data/biochar-trial-2025
    - type: paper
      doi: 10.1234/biochar.2025.001
---
```

Notes without `federation.publish: true` stay entirely local.

#### Obsidian Plugin (Optional Enhancement)

An Obsidian community plugin could provide:
- A sidebar panel showing federation status of the current note
- A command palette action: "Publish to KOI Network"
- A graph view overlay showing which notes are federated
- Status indicators in the file explorer (local-only vs. federated)
- A "KOI Librarian" panel showing the agent's recent activity

This is a medium-term enhancement; the file-watcher approach works without any plugin.

---

### 1B: Without Obsidian

For users who don't use Obsidian, the local KOI node accepts knowledge from multiple sources:

#### Option 1: Markdown Files (Any Editor)

Same file-watcher sensor, just pointed at a regular directory:

```yaml
# config.yaml
sensor:
  type: markdown_directory
  path: ~/knowledge/
  patterns:
    - "**/*.md"
    - "**/*.txt"
  ignore:
    - "**/node_modules/**"
    - "**/.git/**"
```

#### Option 2: CLI Ingestion

A command-line tool for direct knowledge input:

```bash
# Ingest a document
koi-local ingest ./report.pdf --tags "soil-carbon,MRV" --publish

# Ingest from URL
koi-local ingest https://example.com/paper.html --extract-entities

# Ingest structured data
koi-local ingest ./monitoring-data.csv --schema soil_monitoring

# Query local knowledge
koi-local search "biochar application rates"

# Check federation status
koi-local federation status
```

#### Option 3: API Ingestion

A local HTTP API for programmatic access:

```python
# Local KOI API server (FastAPI)
# POST /api/ingest
{
    "content": "Field trial results...",
    "metadata": {
        "title": "Biochar Trial Results 2025",
        "tags": ["soil-carbon", "biochar"],
        "source": "manual_entry"
    },
    "federation": {
        "publish": true,
        "visibility": "public"
    }
}
```

#### Option 4: MCP Server (For AI Agents)

A local MCP server that lets Claude Code, ChatGPT, or other AI tools interact with your local KOI:

```json
{
    "mcpServers": {
        "local-koi": {
            "command": "python",
            "args": ["-m", "koi_local.mcp_server"],
            "env": {
                "KOI_VAULT_PATH": "~/obsidian-vault",
                "KOI_DB_PATH": "~/.koi/local.db",
                "KOI_FEDERATION_ENABLED": "true"
            }
        }
    }
}
```

MCP tools exposed:
- `search_local_knowledge` — Search your local knowledge graph
- `ingest_note` — Add a new knowledge object
- `get_federation_status` — See what's published to the network
- `preview_federation` — Preview how a note would appear on the network
- `get_local_stats` — Knowledge base statistics

---

### Local Storage Options

| Option | Best For | Dependencies | Offline? |
|--------|----------|-------------|----------|
| **SQLite + local embeddings** | Single user, minimal setup | Python, ollama | Full offline |
| **SQLite + OpenAI embeddings** | Single user, better quality | Python, OpenAI API key | Needs API for embeddings |
| **PostgreSQL + pgvector** | Team use, production-grade | PostgreSQL, Docker | Full offline (local models) |
| **File-based RID cache only** | Minimal, KOI-net native | Python, koi-net | Full offline |

#### Minimal Local Setup (SQLite)

```python
# koi_local/store.py — Lightweight local storage

import sqlite3
import json

class LocalKOIStore:
    """SQLite-based local KOI store. Zero external dependencies beyond Python."""

    def __init__(self, db_path: str = "~/.koi/local.db"):
        self.db = sqlite3.connect(db_path)
        self._init_schema()

    def _init_schema(self):
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS knowledge_objects (
                rid TEXT PRIMARY KEY,
                cid TEXT,
                version INTEGER DEFAULT 1,
                event_type TEXT,
                title TEXT,
                content TEXT,
                tags TEXT,              -- JSON array
                links TEXT,             -- JSON array
                frontmatter TEXT,       -- JSON object
                federation_status TEXT DEFAULT 'local',
                -- local | pending | published | retracted
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS triples (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                subject_rid TEXT,
                predicate TEXT,
                object_rid TEXT,         -- NULL if object is literal
                object_literal TEXT,     -- NULL if object is RID
                source_rid TEXT,         -- Which note generated this triple
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS federation_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                rid TEXT,
                action TEXT,            -- publish | update | retract
                target_network TEXT,    -- e.g., "regen-koi"
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                status TEXT,            -- success | failed | pending
                details TEXT            -- JSON
            );

            CREATE INDEX IF NOT EXISTS idx_triples_subject
                ON triples(subject_rid);
            CREATE INDEX IF NOT EXISTS idx_triples_predicate
                ON triples(predicate);
            CREATE INDEX IF NOT EXISTS idx_federation_rid
                ON federation_log(rid);
        """)
```

---

## Part 2: Librarian Agents

### What Is a Librarian Agent?

A **librarian agent** is an AI-powered service that sits between a local KOI node and the Regen Network KOI. It performs the curatorial work of:

1. **Selection** — Deciding which local knowledge objects are relevant and ready for the network
2. **Transformation** — Converting local knowledge into network-compatible formats (RDF triples, proper ontology alignment)
3. **Annotation** — Adding metadata, canonical categories, and provenance information
4. **Quality assurance** — Checking for completeness, accuracy, and alignment with network standards
5. **Publication** — Emitting properly-formed KOI events to the Regen coordinator
6. **Monitoring** — Tracking what's been published, watching for updates, handling retractions

### Why "Librarian"?

The metaphor is intentional. Like a real librarian, these agents:
- Don't create knowledge — they **organize, curate, and connect** it
- Understand both the local collection and the broader catalog
- Apply classification standards (Dewey Decimal → canonical categories)
- Help patrons (users) find what they need
- Decide what goes on the public shelves vs. the restricted stacks
- Maintain provenance and attribution

### Librarian Agent Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    LIBRARIAN AGENT                            │
│                                                              │
│  ┌────────────────────────────────────────────────────────┐  │
│  │                    INTAKE LAYER                         │  │
│  │                                                         │  │
│  │  Watches local KOI node for events:                     │  │
│  │  • NEW notes marked federation.publish: true            │  │
│  │  • UPDATE events on previously published notes          │  │
│  │  • FORGET events (trigger retraction)                   │  │
│  │  • Manual publish requests from user                    │  │
│  └────────────────────────┬───────────────────────────────┘  │
│                           │                                  │
│                           ▼                                  │
│  ┌────────────────────────────────────────────────────────┐  │
│  │                 CURATION PIPELINE                       │  │
│  │                                                         │  │
│  │  ┌─────────────┐  ┌─────────────┐  ┌───────────────┐  │  │
│  │  │  Relevance  │→ │  Quality    │→ │  Ontology     │  │  │
│  │  │  Filter     │  │  Check      │  │  Alignment    │  │  │
│  │  │             │  │             │  │               │  │  │
│  │  │ • Topic fit │  │ • Complete? │  │ • Map tags →  │  │  │
│  │  │ • Novelty   │  │ • Sourced?  │  │   canonical   │  │  │
│  │  │ • Maturity  │  │ • Coherent? │  │   categories  │  │  │
│  │  │             │  │ • No PII?   │  │ • Generate    │  │  │
│  │  │             │  │             │  │   RDF triples │  │  │
│  │  └─────────────┘  └─────────────┘  └───────────────┘  │  │
│  │                                                         │  │
│  │  ┌─────────────┐  ┌─────────────┐  ┌───────────────┐  │  │
│  │  │  Entity     │→ │  RID        │→ │  Provenance   │  │  │
│  │  │  Resolution │  │  Mapping    │  │  Annotation   │  │  │
│  │  │             │  │             │  │               │  │  │
│  │  │ • Dedup vs  │  │ • Local RID │  │ • Source note │  │  │
│  │  │   existing  │  │   → network │  │ • Author      │  │  │
│  │  │   network   │  │   RID       │  │ • Timestamp   │  │  │
│  │  │   entities  │  │ • Stable    │  │ • CAT receipt │  │  │
│  │  │ • Merge vs  │  │   mapping   │  │ • Evidence    │  │  │
│  │  │   create    │  │             │  │   links       │  │  │
│  │  └─────────────┘  └─────────────┘  └───────────────┘  │  │
│  └────────────────────────┬───────────────────────────────┘  │
│                           │                                  │
│                           ▼                                  │
│  ┌────────────────────────────────────────────────────────┐  │
│  │                  PUBLICATION LAYER                       │  │
│  │                                                         │  │
│  │  • Constructs KOI-net Bundle with proper schema         │  │
│  │  • Signs with local node's key (SignedEnvelope)         │  │
│  │  • Emits NEW/UPDATE/FORGET to Regen coordinator         │  │
│  │  • Logs federation action for audit trail               │  │
│  │  • Updates local federation_status                      │  │
│  └────────────────────────────────────────────────────────┘  │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Librarian Agent Types

Three tiers of librarian agent, from simple to sophisticated:

#### Tier 1: Rules-Based Librarian (No LLM Required)

A deterministic agent that applies simple rules:

```python
class RulesLibrarian:
    """
    Simple rules-based librarian. No LLM needed.
    Publishes notes that have federation.publish: true
    and maps tags to canonical categories using a lookup table.
    """

    TAG_TO_CANONICAL = {
        "carbon": "eco_credit",
        "soil-carbon": "eco_credit",
        "biochar": "eco_credit",
        "governance": "governance",
        "proposal": "governance",
        "funding": "funding",
        "grant": "funding",
        "water": "water",
        "watershed": "water",
        "collaboration": "collaboration",
        "partnership": "collaboration",
        # ... extensible mapping
    }

    def should_publish(self, bundle_contents: dict) -> bool:
        """Check if a note should be federated."""
        federation = bundle_contents.get("federation", {})
        return federation.get("publish", False)

    def map_canonical_categories(self, tags: list[str]) -> list[str]:
        """Map local tags to Regen canonical categories."""
        categories = set()
        for tag in tags:
            canonical = self.TAG_TO_CANONICAL.get(tag.lower())
            if canonical:
                categories.add(canonical)
        return list(categories) or ["general"]

    def generate_triples(self, bundle_contents: dict) -> list[dict]:
        """Generate basic RDF triples from note structure."""
        rid = bundle_contents["rid"]
        triples = []

        # Title triple
        triples.append({
            "subject": rid,
            "predicate": "regx:title",
            "object": bundle_contents["title"]
        })

        # Tag/category triples
        for category in self.map_canonical_categories(bundle_contents["tags"]):
            triples.append({
                "subject": rid,
                "predicate": "regx:canonicalPredicate",
                "object": category
            })

        # Link triples (from wikilinks)
        for link in bundle_contents.get("links", []):
            triples.append({
                "subject": rid,
                "predicate": f"regx:{link['relationship']}",
                "object": link["target_name"]
            })

        return triples
```

#### Tier 2: LLM-Assisted Librarian (Local or API)

Uses an LLM to understand content and generate richer metadata:

```python
class LLMLibrarian:
    """
    LLM-assisted librarian. Uses a local model (ollama) or API
    to understand content, extract entities, and generate
    high-quality triples aligned with the Regen ontology.
    """

    SYSTEM_PROMPT = """You are a knowledge librarian for the Regen Network
    Knowledge Organization Infrastructure (KOI). Your job is to:

    1. Read a knowledge note from a user's local vault
    2. Extract entities (people, organizations, concepts, methods, places)
    3. Identify relationships between entities
    4. Map content to Regen canonical categories:
       eco_credit, finance, funding, governance, water,
       creation, leadership, collaboration, location, general
    5. Generate a concise summary suitable for network publication
    6. Assess whether the content is ready for federation (complete,
       sourced, non-private)

    Output structured JSON following the schema provided."""

    def curate(self, note_content: str, frontmatter: dict) -> dict:
        """Use LLM to curate a note for federation."""
        # This would call ollama or an API
        prompt = f"""Analyze this knowledge note for federation
        to the Regen Network KOI.

        Frontmatter: {json.dumps(frontmatter)}

        Content:
        {note_content}

        Extract:
        1. entities: list of {{name, type, description}}
        2. relationships: list of {{subject, predicate, object}}
        3. canonical_categories: list from the allowed set
        4. summary: 2-3 sentence summary for the network
        5. quality_assessment: {{
             completeness: 0-1,
             has_sources: bool,
             has_pii: bool,
             ready_for_federation: bool,
             issues: list of strings
           }}
        """
        # Returns structured curation result
        return self._call_llm(prompt)

    def resolve_entities(
        self,
        local_entities: list[dict],
        network_entities: list[dict]
    ) -> list[dict]:
        """Resolve local entities against existing network entities."""
        prompt = f"""Given these entities extracted from a local note:
        {json.dumps(local_entities)}

        And these existing entities in the Regen KOI network:
        {json.dumps(network_entities)}

        For each local entity, determine:
        1. Does it match an existing network entity? (entity resolution)
        2. If yes, should we merge or keep separate?
        3. If no, this is a new entity for the network.

        Return resolution decisions as JSON."""
        return self._call_llm(prompt)
```

#### Tier 3: Autonomous Librarian (Full Agent)

A fully autonomous agent that proactively curates and maintains knowledge:

```python
class AutonomousLibrarian:
    """
    Fully autonomous librarian agent. Runs continuously, monitors
    both local vault and network state, proactively suggests
    federation actions, and maintains knowledge quality over time.
    """

    async def run(self):
        """Main agent loop."""
        while True:
            # 1. Check for new/updated local notes
            local_events = await self.poll_local_node()
            for event in local_events:
                await self.process_local_event(event)

            # 2. Check for network updates that relate to local knowledge
            network_events = await self.poll_network()
            for event in network_events:
                await self.process_network_event(event)

            # 3. Proactive maintenance
            await self.check_stale_publications()
            await self.suggest_federation_candidates()
            await self.update_entity_resolutions()

            await asyncio.sleep(60)  # Check every minute

    async def process_local_event(self, event):
        """Process a local knowledge event."""
        if event.type == "NEW":
            if self.should_auto_publish(event.bundle):
                await self.curate_and_publish(event.bundle)
            else:
                await self.suggest_publication(event.bundle)

        elif event.type == "UPDATE":
            if self.is_published(event.rid):
                await self.curate_and_update(event.bundle)

        elif event.type == "FORGET":
            if self.is_published(event.rid):
                await self.retract_from_network(event.rid)

    async def process_network_event(self, event):
        """React to network events that relate to local knowledge."""
        # Example: A network entity was updated that relates to
        # something in our local vault. Notify the user or
        # auto-update the local note.
        related_local = self.find_related_local(event.rid)
        if related_local:
            await self.notify_user(
                f"Network update to {event.rid} may affect "
                f"your note: {related_local.title}"
            )

    async def suggest_federation_candidates(self):
        """Proactively suggest local notes for federation."""
        unpublished = await self.get_unpublished_notes()
        for note in unpublished:
            score = await self.assess_federation_value(note)
            if score > 0.7:
                await self.notify_user(
                    f"Your note '{note.title}' could be valuable "
                    f"to the network (relevance: {score:.0%}). "
                    f"Would you like to publish it?"
                )

    async def check_stale_publications(self):
        """Check for published content that may be outdated."""
        published = await self.get_published_notes()
        for note in published:
            if note.local_updated_at > note.last_federated_at:
                await self.notify_user(
                    f"Your note '{note.title}' has been updated "
                    f"locally but not on the network. Update?"
                )
```

---

### Federation Protocol

#### How Knowledge Flows from Local → Network

```
Local Note (Obsidian)
    │
    │  1. User creates/edits note with federation frontmatter
    │
    ▼
Obsidian Sensor
    │
    │  2. Detects change, generates RID, emits event
    │
    ▼
Local KOI Node
    │
    │  3. Processes event, stores in local cache + SQLite
    │
    ▼
Librarian Agent (Intake)
    │
    │  4. Checks federation.publish flag
    │  5. Runs curation pipeline (quality, ontology, entities)
    │
    ▼
Librarian Agent (Publication)
    │
    │  6. Constructs network-compatible Bundle:
    │     - Maps local RID → network RID namespace
    │       orn:local.note:vault/path → orn:regen.contribution:<hash>
    │     - Generates RDF triples aligned with Regen ontology
    │     - Adds provenance (source vault, author, timestamp)
    │     - Adds canonical categories
    │     - Creates CAT receipt
    │
    │  7. Wraps in SignedEnvelope (node's key pair)
    │
    ▼
Regen KOI Coordinator
    │
    │  8. Validates envelope signature
    │  9. Processes NEW/UPDATE event
    │ 10. Routes to Fuseki, embeddings, etc.
    │
    ▼
Regen KOI Network
    (Available via MCP server, SPARQL, etc.)
```

#### RID Namespace Design

| Scope | RID Pattern | Example |
|-------|------------|---------|
| Local note | `orn:local.note:<vault>/<path>` | `orn:local.note:myresearch/biochar-trials.md` |
| Local entity | `orn:local.entity:<vault>/<name>` | `orn:local.entity:myresearch/biochar` |
| Network contribution | `orn:regen.contribution:<hash>` | `orn:regen.contribution:a1b2c3d4e5f6` |
| Network entity | `orn:regen.entity:<name>` | `orn:regen.entity:biochar` |
| Librarian agent | `orn:koi-net.agent:librarian-<name>+<keyhash>` | `orn:koi-net.agent:librarian-myresearch+0abc...` |

The librarian maintains a **stable mapping** between local RIDs and network RIDs so that updates and retractions work correctly.

#### Federation Policies

Users can define policies that govern their librarian agent's behavior:

```yaml
# ~/.koi/federation-policy.yaml

# Which network(s) to federate with
networks:
  - name: regen-koi
    coordinator_url: https://koi.regen.network/koi-net
    auto_publish: false         # Require explicit opt-in per note
    default_visibility: protected

# Content rules
content_rules:
  # Never publish notes matching these patterns
  never_publish:
    - "daily-notes/**"
    - "private/**"
    - "**/drafts/**"

  # Always require these frontmatter fields
  required_fields:
    - title
    - tags

  # Minimum quality thresholds (for LLM librarian)
  min_completeness: 0.6
  require_sources: false        # Set true for academic rigor

# Topic alignment
topic_mapping:
  # Map your personal tags to network canonical categories
  "regen-ag": "eco_credit"
  "soil": "eco_credit"
  "water-quality": "water"
  "dao": "governance"
  "community": "collaboration"
  # Unmapped tags get "general"

# Rate limits
rate_limits:
  max_publications_per_day: 20
  max_updates_per_hour: 10
```

---

## Part 3: Implementation Roadmap

### Phase 0: Minimal Viable Local KOI (2-3 weeks)

**Goal**: A working local KOI node you can run on your laptop.

**Deliverables**:
- [ ] `koi-local` Python package with SQLite store
- [ ] Markdown directory sensor (file watcher)
- [ ] Basic RID generation and CID deduplication
- [ ] CLI: `koi-local init`, `koi-local ingest`, `koi-local search`
- [ ] Local knowledge query (full-text search over SQLite)

**Dependencies**: Python 3.11+, no external services.

**Runs without**: Obsidian, LLM, network connection, PostgreSQL.

### Phase 1: Obsidian Integration + Rules Librarian (2-3 weeks)

**Goal**: Obsidian users can federate notes to Regen KOI.

**Deliverables**:
- [ ] Obsidian sensor (file watcher with frontmatter parsing)
- [ ] Federation frontmatter convention documented
- [ ] Rules-based librarian (tag → category mapping, basic triples)
- [ ] Federation protocol: local → Regen coordinator
- [ ] CLI: `koi-local federate`, `koi-local federation status`
- [ ] Federation policy YAML support

**Dependencies**: Phase 0, network connectivity to Regen coordinator.

### Phase 2: LLM Librarian + Entity Resolution (3-4 weeks)

**Goal**: Intelligent curation with entity resolution against the network.

**Deliverables**:
- [ ] LLM-assisted librarian (ollama for local, OpenAI/Anthropic for API)
- [ ] Entity extraction and resolution against Regen KOI entities
- [ ] Quality assessment pipeline
- [ ] Ontology alignment (local triples → Regen ontology)
- [ ] Local embeddings (optional, via ollama or API)
- [ ] Local MCP server for AI agent access to local KOI

**Dependencies**: Phase 1, ollama or LLM API key.

### Phase 3: Autonomous Librarian + Bidirectional Sync (4-6 weeks)

**Goal**: Fully autonomous federation with bidirectional awareness.

**Deliverables**:
- [ ] Autonomous librarian agent (continuous monitoring)
- [ ] Bidirectional network awareness (network → local notifications)
- [ ] Proactive federation suggestions
- [ ] Stale content detection and update prompts
- [ ] Obsidian plugin for federation UX
- [ ] Multi-network support (federate to multiple KOI networks)

**Dependencies**: Phase 2, stable Regen KOI API.

### Phase 4: Multi-User + Team Libraries (6-8 weeks)

**Goal**: Team/org librarian agents with shared governance.

**Deliverables**:
- [ ] Team KOI node (shared PostgreSQL + pgvector)
- [ ] Multiple librarian agents with different curation policies
- [ ] Shared vault federation (multiple contributors, single output)
- [ ] Access control for team vs. individual publications
- [ ] Dashboard for team federation monitoring

**Dependencies**: Phase 3, PostgreSQL deployment.

---

## Key Design Decisions

### 1. Local-First, Federation-Second

The local KOI node must be fully functional offline. Federation is an opt-in addition, not a requirement. This ensures:
- Data sovereignty (your knowledge stays yours)
- No vendor lock-in (works without Regen network)
- Resilience (network outages don't affect local use)
- Privacy (unpublished notes never leave your machine)

### 2. Explicit Opt-In for Federation

Nothing is published without the user's explicit intent:
- Frontmatter `federation.publish: true` in individual notes
- Or manual CLI command: `koi-local federate <note>`
- Or approval of librarian agent suggestions
- Never: automatic bulk publishing

### 3. Librarian Agents, Not Direct Publication

Users don't publish directly to the network. Librarian agents mediate, because:
- **Quality gate**: Ensures content meets network standards
- **Ontology alignment**: Translates local structure to network schema
- **Entity resolution**: Prevents duplicate entities on the network
- **Provenance**: Generates proper CAT receipts and RID mappings
- **Reversibility**: Can retract cleanly if needed

### 4. Progressive Complexity

Start simple, add sophistication as needed:
- Tier 1 (rules) → Tier 2 (LLM) → Tier 3 (autonomous)
- SQLite → PostgreSQL
- CLI → MCP → Obsidian plugin
- Single network → Multi-network federation

---

## Mapping to KOI-net Primitives

| Local Concept | KOI-net Primitive | Notes |
|---------------|-------------------|-------|
| Obsidian note | Bundle | Manifest (RID + timestamp + hash) + Contents (note data) |
| Note change | Event (NEW/UPDATE/FORGET) | Emitted by Obsidian sensor |
| Local KOI node | Partial or Full Node | Partial for individuals, Full for teams |
| Librarian agent | Agent Bundle (orn:koi-net.agent:librarian-*) | Registered on the network with profile |
| Tag → category | Bundle handler logic | Maps local taxonomy to network canonical categories |
| Wikilink | RDF triple (references predicate) | Resolved to RIDs during curation |
| Federation policy | Node configuration | Controls librarian behavior |
| Published note | Network Bundle with network RID | Distinct from local RID, mapping maintained |

---

## Relationship to Existing Regen KOI

This proposal **complements** the existing Regen KOI infrastructure:

| Existing | This Proposal |
|----------|---------------|
| 9 platform sensors (GitHub, Discourse, etc.) | + Local vault sensor (Obsidian, markdown dirs) |
| Central coordinator processes everything | + Distributed curation via librarian agents |
| Content from public platforms | + Content from private/personal knowledge bases |
| Automated extraction (Gemini Flash) | + Human-curated + LLM-assisted extraction |
| 16 MCP tools for querying | + Local MCP tools for personal knowledge + federation |
| Regen-specific ontology | + Mapping layer from personal ontology → Regen |

The librarian agent pattern directly implements the "Agent wrapper" concept from the [Networked Knowledge Agents via KOI](./networked-knowledge-agents-via-koi.md) document — but specialized for the "personal knowledge → network" federation use case rather than the "wrap an existing AI agent" use case.

---

## Open Questions

1. **Network RID authority**: When a librarian publishes a local note, who assigns the network RID? The librarian (deterministic hash) or the coordinator (centralized assignment)?

2. **Conflict resolution**: If two librarians publish conflicting information about the same entity, how is this resolved? (Likely: both exist with different provenance, synthesis handles conflict.)

3. **Retraction propagation**: When a user unpublishes a note, how quickly and completely is it removed from the network? (FORGET events, but caches may retain.)

4. **Incentive alignment**: Why would individuals spend effort curating knowledge for the network? (Reputation, reciprocal access, mission alignment, service offerings.)

5. **Obsidian plugin governance**: Should this be an official Regen plugin or community-maintained? (Start community, formalize if adoption warrants.)

6. **Embedding model alignment**: Should local embeddings use the same model as the network (OpenAI text-embedding-3-large) for compatibility? (Yes for search quality, but adds API dependency.)

---

## Changelog

- **2026-02-27**: Initial proposal — local KOI architecture (with/without Obsidian), librarian agent tiers, federation protocol, implementation roadmap
