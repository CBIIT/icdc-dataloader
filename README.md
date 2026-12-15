# NCI ICDC/CTDC Data Loader
This is the documentation index for the NCI ICDC/CTDC Data Loader

[![Codacy Badge](https://api.codacy.com/project/badge/Grade/f4d5afb8403642dbab917cb4aa4ef47d)](https://www.codacy.com/manual/FNLCR_2/icdc-dataloader?utm_source=github.com&amp;utm_medium=referral&amp;utm_content=CBIIT/icdc-dataloader&amp;utm_campaign=Badge_Grade)

## Module List
The NCI ICDC/CTDC Data Loader includes multiple data loading modules:

-   **Data Loader**
    -   The Data Loader module is a versatile Python application used to load data into a Neo4j database.
    -   [Data Loader Documentation](docs/data-loader.md)

-   **File Copier**
    -   The File Copier module copies files from a source URL to a designated AWS S3 Bucket.
    -   [File Copier Documentation](docs/file-copier.md)
    
-   **File Loader**
    -   The File Loader module processes incoming S3 files and then calls the Data Loader module to load the processed file data into a Neo4j database.
    -   [File Loader Documentation](docs/file-loader.md)
    
-   **Model Converter**
    -   The Model Converter uses a combination of YAML format schema files, a YAML formatted properties files, and a GraphQL formatted queries file to generate a GraphQL formatted schema.
    -   [Model Converter Documentation](docs/model-converter.md)

## Load OpenSearch indexes locally
`es_loader.py` rebuilds the configured indexes, including the JBrowse
`reference` index, from data already in Neo4j. It uses the backend's index
definitions and [`config/es_loader.local.yml`](config/es_loader.local.yml),
which targets the local Docker Neo4j (`7688`) and OpenSearch (`9202`) services.
For JBrowse, `Config.jbrowse.reference_catalog_manifest_url` points to
`current.yml`. The manifest's `catalog_url` may point to a raw GitHub branch
URL or a specific commit. You can also configure a direct
`reference_catalog_url` or a local `reference_catalog_file` without a manifest.
If no catalog is configured, or the configured manifest has no `catalog_url`,
the loader warns and skips the `reference` index while loading other indexes.
If catalog resolution or reference indexing fails, the loader logs the error,
marks `reference` as `ERROR!` in the summary, and continues with the other
indexes. A reference rebuild loads a staging index and atomically publishes it
as the `reference` alias when complete, removing summaries for studies or file
formats no longer present. The existing index stays available if staging fails.
If the source files load fails or the source index is missing, the reference
rebuild does not start.

When this project is checked out under `apps/` in `bento-icdc-shared-packages`,
run from this project root:

```bash
python es_loader.py \
  ../bento-icdc-backend/src/main/resources/yaml/es_indices_icdc.yml \
  config/es_loader.local.yml
```

This recreates the indexes it manages. For a deployed service, pass that
environment's index definitions and a config with its Neo4j, OpenSearch,
and file service settings.
