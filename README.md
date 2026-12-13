# Unstructured Integration

This repository provides the **File Transform** pipeline node, which prepares documents in **DDOE** for retrieval with **[Unstructured Transform](https://docs.unstructured.io/transform/overview)**. Every document that reaches the node is partitioned, chunked and embedded by Unstructured, and the result is stored in the same dataset, ready to be loaded into a vector store.

## Features

- **One node, full preprocessing**: partition, chunk and embed run as a single Unstructured job per document.
- **PDFs, Office files, HTML, email, images and about 70 other formats**, with a vision-model strategy for scanned and layout-heavy pages.
- **Charts and pictures described**: with the `vlm` strategy, charts and pictures are described in words and the description becomes part of the chunk text.
- **Section-aware chunks**: chunks follow the document's titles, and tables keep their HTML structure.
- **Embeddings included**: every chunk carries an OpenAI `text-embedding-3-small` vector (1536 dimensions).
- **Traceable output**: the source item records the chunks item, the settings used and the Unstructured job ID.

## Prerequisites

- **Unstructured API key**: sign in at [transform.unstructured.io](https://transform.unstructured.io/get-started) and copy the API key.
- **DDOE integration**: when installing the app, select or create the **Unstructured API key** integration (type *Key Value*) holding that key. The node receives it as `UNSTRUCTURED_API_KEY`.

## Pipeline Nodes

- **File Transform**

  - Takes an item, sends the file to Unstructured and returns the same item once its chunks are stored.

  | Setting | Options | Default | Notes |
  | --- | --- | --- | --- |
  | Partition strategy | `fast`, `hi_res`, `vlm` | `vlm` | Can be set for any of the 70+ formats. It changes the result for files with a page layout or pictures, such as PDFs, images and PowerPoint; a text format such as HTML gives the same result with every strategy. Only `vlm` describes charts and pictures. |
  | Chunk size (characters) | 1000, 1500, 2000, 3000 | 2000 | Maximum chunk length, using Unstructured's `chunk_by_title` strategy. |

  - **Chunks item**: `/unstructured/<item id>.json` in the same dataset, named after the ID of the source item. Its `metadata.user.unstructured.source_item_id` points back to the source item. The file is a list with one entry per chunk:

    | Field | Content |
    | --- | --- |
    | `chunk_index` | Position of the chunk in the document |
    | `element_id` | Unstructured element ID |
    | `type` | Element type, for example `CompositeElement` or `Table` |
    | `page_number` | Page of the chunk, `null` for formats without pages |
    | `text` | Chunk text |
    | `text_as_html` | HTML of the tables in the chunk, `null` when it has none. For a file partitioned with `vlm`: HTML of the whole chunk, with its headings, paragraphs, tables and picture descriptions |
    | `embedding` | 1536-dimension vector |

  - **Source item**: `metadata.user.unstructured` holds `chunks_item_id`, `n_chunks`, `characters`, `pages`, `strategy`, `max_characters`, `embedder`, `job_id` and `processed_at`. Queries must be embedded with the model named in `embedder`.

  - **Triggers**: when the pipeline starts on item creation, exclude the `/unstructured` folder in the trigger filter, for example `{"dir": {"$ne": "/unstructured"}}`. Chunks files are regular items, so without the filter each one starts an execution, which the node fails because it rejects its own chunks files.

## Limits

Unstructured enforces these per account:

- **50 MB per file**. Larger files fail with `file_too_large`.
- **5 active jobs**. The node waits and retries when the account is at the limit, so documents queue instead of failing. The service runs up to 5 documents at a time for that reason.

## Tests

```
python -m unittest discover -s tests
```

The tests run against a mocked Unstructured service and need no credentials.

## Acknowledgments

This project uses **[Unstructured Transform](https://docs.unstructured.io/transform/overview)**, a hosted service of [Unstructured](https://unstructured.io). Use of the service is subject to Unstructured's terms and to the plan of the account that owns the API key.
