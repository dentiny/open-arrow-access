# Source blob fields

Built-in readers use Arrow field metadata `open-arrow-sink:blob="uri"` only for
selected external content URLs. A blob-aware sink can download that content or
retain its URI according to the consumer's ingest/reference policy.

| Source/view | Marked field paths |
| --- | --- |
| PMC selected content representation | `content_url` |
| CourtListener explicit document-URL view | `documents.opinion_file_url`, `documents.cluster_pdf_url` |

Already-materialized payload bytes remain ordinary, unmarked binary columns:

| Source/view | Unmarked payload field paths |
| --- | --- |
| BinaryDecoder / binary attachment | `data` |
| ArchiveAccessor | `data` |
| arXiv article downloads, bulk TAR records and source packages | `data` |
| arXiv content / LaTeX records | `data` |
| BHL page records | `data` |
| MECA selected package members | `data` |
| Gutenberg whole-book rows | `files[].data`, `raw_rdf` |
| WARC Arrow / Common Crawl native Arrow view | `body` |

These bytes have already been read by the source. Automatically marking them
would make a blob-aware sink change an ordinary binary column to native Blob
storage, even when the consumer did not request that schema change. WARC keeps
its BinaryView type and parser-owned buffers; the source does not cast or copy
its bodies to select an output storage format.

Only selected content URLs are annotated. PMC selects one content format;
CourtListener document URLs require an explicit media root/accessor. Other
format URLs, Gutenberg file URIs, DOI/website links, provenance paths and
filenames stay ordinary metadata. Typed text and caller/upstream-owned schemas
are not automatically annotated either.

`blob_uri_field` preserves field types, nullability and existing metadata without
a sink dependency. Consumers must preserve matching field metadata through
projections and nested array rebuilds. A nested field is part of its array's
DataType, so changing only the outer schema is insufficient.

The existing `blob_bytes_field` helper remains available for consumers that
explicitly choose native Blob storage for their bytes; built-in readers do not
call it. Sink backends own blob conversion and physical layout. Explicit
`bytes`/`uri` kinds require open-arrow-sink 0.6.5 or newer; its legacy `true`
marker remains supported with type inference.
