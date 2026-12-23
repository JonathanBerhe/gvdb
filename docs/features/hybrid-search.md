# Hybrid search

Combine **dense vector similarity**, **sparse learned retrieval**, and **BM25 full-text** in a single query. Weighted reciprocal rank fusion (RRF) merges the results: a document at rank `r` of a query gets `weight / (60 + r)`, and the sum over the queries ranks the final top-k.

This typically outperforms any single modality, especially for RAG.

## Why hybrid

- Dense vectors capture **semantic** similarity but miss exact term matches.
- Sparse vectors / BM25 capture **lexical** matches but miss semantics.
- Weighted fusion lets you tune the blend per query or workload.

## Two-way hybrid (dense + BM25)

```python
results = client.hybrid_search(
    "docs",
    query_vector=[0.1]*768,
    text_query="running shoes",
    text_field="description",     # metadata field to BM25-index
    top_k=10,
    vector_weight=0.6,
    text_weight=0.4,
    return_metadata=True,
)
for r in results:
    print(r.id, r.distance, r.metadata["description"])
```

`text_field` points to a metadata string column. BM25 is computed over that field with Lucene-style IDF.

## Three-way hybrid (dense + sparse + BM25)

Sparse vectors are plain `dict[int, float]` — see [sparse vectors](sparse-vectors.md).

```python
results = client.hybrid_search(
    "docs",
    query_vector=dense_query,
    sparse_query={42: 0.7, 137: 0.5},
    text_query="running shoes",
    text_field="description",
    top_k=10,
    vector_weight=0.5,
    text_weight=0.2,
    sparse_weight=0.3,
    return_metadata=True,
)
```

## Weight tuning

A weight scales the part of its query in the sum. The constant 60 of the RRF formula is fixed. A weight that you do not set is `0.5` for each query in the request:

| Parameter | Default | Meaning |
|-----------|---------|---------|
| `vector_weight` | `0.5` | Dense vector contribution |
| `text_weight` | `0.5` | BM25 contribution |
| `sparse_weight` | `0.5` | Sparse contribution |

A weight of `0.0` turns its query off. A weight must be `0` or more, and at least one query in the request needs a weight above `0`. The server refuses other weights with `INVALID_ARGUMENT`.

Typical starting points:

- **Dense-heavy** (semantic): `vector=0.7, text=0.3`
- **Lexical-heavy** (exact terms): `vector=0.3, text=0.7`
- **Balanced three-way**: `vector=0.5, text=0.2, sparse=0.3`

## Filtering

Any metadata predicate works alongside hybrid search:

```python
results = client.hybrid_search(
    "docs",
    query_vector=dense_query,
    text_query="running shoes",
    text_field="description",
    filter_expression="category = 'footwear' AND in_stock = true",
    top_k=10,
)
```

Each query (dense, BM25 text, sparse) collects its best 3 × `top_k` documents that match the filter and have not expired. If few of the first documents match, the query searches further.

See [metadata filtering](metadata-filtering.md).

## Which documents a search returns

The ranks count over the whole collection. In a cluster, the query node asks one data node of each shard for its best documents, merges the lists of each query, and then does the fusion. If no data node of a shard answers, the search fails, because a result without that shard is not complete.

A document is a result only if at least one query with a weight above `0` finds it. A text query finds the documents that have at least one of its words. A sparse query finds the documents that share an index with it. Thus a search without a dense query can return fewer than `top_k` results.

The BM25 score of a document uses the word statistics of its segment, not of the whole collection.

## Speed

Each segment keeps one BM25 index in memory for each `text_field` that a search named, and one index for its sparse vectors. The first search that needs an index builds it, so this search is slower than the next ones.

Each write to a growing segment drops its indexes, and the next hybrid search builds them again. A sealed segment builds each index only once while it is loaded. After a change of a sealed segment, the next hybrid search builds only the index of its replaced vectors.

## Return shape

Each `SearchResult` carries `id`, `distance` (the RRF sum, a higher value is a better match), and optional `metadata`. There is no separate `score` field. Use `distance` for both pure vector and hybrid results.

## See also

- [Sparse vectors](sparse-vectors.md) — ingesting SPLADE-style embeddings
- [RAG use case](../use-cases/rag.md) — end-to-end hybrid RAG pipeline
- [Client API — hybrid_search](../python-sdk/client.md#hybrid-search)
