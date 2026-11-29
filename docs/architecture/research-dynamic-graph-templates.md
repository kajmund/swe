# Proposal: Question-specific research graphs and reusable templates

Status: architecture proposal / experiment specification (2026-11-29). Not an implementation decision or validated performance claim.

## Motivation
Research should not require ingest to anticipate every future question. Ingest preserves original documents, text units, provenance, and reusable extracted facts; a research run can construct a temporary, question-specific graph over relevant candidates. This applies to public web research and private corpora such as 200–5,000 contracts or much larger document collections.

## Responsibility boundaries
- **Research** owns research questions, candidate gathering, evidence assessment, domain-specific sources and evaluation criteria.
- **SWE** orchestrates operations, scheduling, branching, budgets/Sweycoins, strategy/template selection, execution and learning from outcomes. All Overgraph and Traverse access from Research goes **through SWE**, never through a bypass.
- **Persistent Overgraph** holds durable knowledge, document/text-unit locators, provenance, validated claims and reusable artifacts.
- **Traverse** is a candidate ephemeral in-memory working graph, specialized to a question. Disk offload/reload, indexing and scale characteristics must be verified experimentally; do not assume product capabilities.
- **JEV** is a candidate bounded selector/ranker of template descriptions. **Laya/JEV** can assess evidence where appropriate; larger models are reserved for planning or genuinely ambiguous cases.

## Logical research cycle
1. **Collect candidates:** internal corpus, existing indexed knowledge, Tavily/web search, other permitted sources. Search hits and hints are *leads*, not evidence.
2. **Explore connections:** expand entities, relationships, clusters and gaps using a question-specific working graph; track source references and confidence/status of every proposed edge.
3. **Evaluate evidence:** verify claims against source spans, assess support/contradiction/unknown, and synthesize only grounded conclusions.
4. **Branch if needed:** a newly discovered subquestion records its parent question, information gap and expected contribution, then repeats the cycle; reuse prior candidates and validated evidence.

These are logical stages, not a mandated execution order. SWE can benchmark batch-first, streaming/interleaved and adaptive strategies.

## Dynamic graph construction
A capable LLM may translate a research question into a **declarative graph template**, not perform a costly call for every node. The template defines node/edge types, extraction and normalization operations, expansion/search hints, provenance requirements, stop criteria and evaluation metrics. SWE validates it against a constrained schema and runs deterministic fulltext/BM25, NER and graph operations wherever possible; route uncertain entity resolution or relational inference to small or stronger models when justified. Preserve ambiguity rather than fabricate links.

Example: “List all locations mentioned in this corpus” yields location mention nodes linked to document/text-unit spans, with optional normalized place entities. A mention is not evidence that a person visited the place. Coverage must include ambiguous names and missed candidates.

## Reusable template library
Store **template definitions** as versioned JSON separately from instantiated working graphs and data. Each includes:
- template_id, version, description, applicable question types, parameters;
- node and edge schema; extraction, normalization and retrieval operations;
- source/provenance contract, safety and access constraints;
- validation criteria, benchmark results, costs and observed failure modes.

Selection path:
1. Retrieve a shortlist using BM25/semantic similarity on descriptions.
2. Ask JEV to rank suitability and coverage for the question, allowing multiple composable templates.
3. Reuse when adequate, adapt when partial, or propose a new template with a capable LLM when no suitable match exists.
4. Validate compatibility, run, record outcomes and improve ranking over time. Never equate model confidence with empirical success.

Illustrative JSON (conceptual, not a deployed SWE schema):

```json
{
  "template_id": "location-mentions",
  "version": 1,
  "description": "Find and source all geographic place mentions in a document corpus",
  "parameters": ["corpus_ref", "question"],
  "nodes": ["Document", "TextUnit", "PlaceMention", "Place"],
  "edges": ["CONTAINS", "MENTIONS", "RESOLVES_TO"],
  "operations": ["retrieve_text_units", "extract_place_mentions", "normalize_candidates", "link_source_spans"],
  "requires_provenance": true,
  "ambiguity_policy": "preserve_unresolved"
}
```

This JSON is a sketch; SWE must define and version the actual validated DSL before execution. Templates must not contain arbitrary executable code.

## Persistence and lifecycle
- Persistent source corpus and validated knowledge remain separate from per-question graph state.
- Working graphs may be checkpointed for resume if Traverse supports it; expiry, data classification, isolation and access control apply.
- Promote only reviewed, provenance-backed knowledge into the durable store.
- Reuse templates across questions and corpora without copying private data into the template library.
- Preserve negative experiment outcomes, benchmark artifacts and reproduction instructions.

## Experiments outside product CI
Use a disposable experiment repository per substantial hypothesis, with HerDr agents working in separate worktrees. Do not trigger full SWE/Research product CI for each exploratory iteration or alter product CI policies merely to accommodate experiments. Pin SWE/Research revisions and use permitted, frozen datasets. When validated, port the valuable change through an ordinary reviewed PR and CI in the owning repository. Archive results before deleting the experiment repo.

Initial comparisons:
- Static ingest graph vs question-specific working graph.
- Deterministic extraction vs LLM extraction vs hybrid.
- Batch-first vs interleaved collection/traversal/evaluation.
- Template reuse vs newly generated templates.
- Cross-domain transfer (contracts, public documents, technical research).

Metrics: evidence recall/precision against labeled source spans, false relation rate, unresolved ambiguity, coverage, latency, memory/disk use, model cost/Sweycoins, and reproducibility. Benchmark source access and privacy constraints. Do not claim wins until measured.

## Open decisions
- Exact SWE API/DSL and existing Overgraph capabilities to reuse.
- Traverse memory limits, disk offload semantics, indexing, and licensing.
- How JEV scores multi-template composition and abstention.
- Dataset selection and gold labels for large-corpus experiments.
- Checkpoint lifecycle, source revisions, tenant isolation and invalidation.

## Guiding principle
**Ingest preserves reusable evidence; Research specifies the question; SWE selects and executes a strategy; Traverse may materialize a temporary question-specific view.** Learning belongs in measured strategy/template outcomes, not unsupported assumptions.
