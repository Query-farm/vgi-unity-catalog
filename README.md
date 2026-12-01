<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Unity Catalog Tables, Grants, Tags and Lineage in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-unity-catalog/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-unity-catalog/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-unity-catalog/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-unity-catalog?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/unity-catalog/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-unity-catalog</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[Unity Catalog](https://www.unitycatalog.io) is the governance layer of the lakehouse, both as the
open-source server (Linux Foundation) and as Databricks Unity Catalog. This worker reads its
metadata through the shared REST API and gives it to you as typed DuckDB tables: catalogs,
schemas, tables, columns, volumes, functions and models, storage locations, grants and
owners, and on Databricks also tags, shares and lineage. It is read-only and never reads
table data.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/unity-catalog/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'unity_catalog' AS unity_catalog (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-unity-catalog@v0.2.0 vgi-unity-catalog-worker'
);

-- The metastore id and region
SELECT metastore_id, cloud, region FROM unity_catalog.main.metastores;

-- Catalogs by type and owner
SELECT name, catalog_type, owner
FROM unity_catalog.main.catalogs
ORDER BY name;

-- Schemas of one catalog (catalog_name is sent to the API)
SELECT name, owner, description
FROM unity_catalog.main.schemas
WHERE catalog_name = 'sales'
ORDER BY name;
```

## Credentials

Every table reads the one secret of type `unity_catalog` in the session. Create it after `ATTACH`,
which registers the type. The field names are the same as those of the `databricks` secret in
[vgi-databricks](https://github.com/Query-farm/vgi-databricks), so the same values work for both
workers.

| Field | Meaning |
|---|---|
| `HOST` (required) | The server URL. For open source this is e.g. `http://localhost:8080`. For Databricks it is the workspace URL (`https://dbc-….cloud.databricks.com`, `https://adb-….azuredatabricks.net`, `https://….gcp.databricks.com`). A bare host name gets `https://`. |
| `TOKEN` | A bearer token: a Databricks personal access token, or an open-source Unity Catalog access token. |
| `CLIENT_ID`, `CLIENT_SECRET` | Databricks OAuth machine-to-machine. The service principal's secret is exchanged at `<HOST>/oidc/v1/token`. The token is cached per process and refreshed on expiry or a 401. |
| `AZURE_TOKEN` | An Azure AD (Entra ID) access token for Azure Databricks. |
| `AUTH_TYPE` | `auto` (the default) uses `TOKEN`, then `CLIENT_ID`/`CLIENT_SECRET`, then `AZURE_TOKEN`, and falls back to no authentication. The explicit values are `pat`, `oauth-m2m`, `azure` and `none`. |
| `FLAVOR` | `auto` (the default) means Databricks for `*.databricks.com` and `*.azuredatabricks.net` hosts, and open source otherwise. You can also set `databricks` or `oss`. It sets the `platform` column and the Catalog Explorer links in `url`. |
| `INCLUDE_BROWSE` | Databricks only. Also list objects the principal can only browse (`include_browse=true`). |
| `PAGE_SIZE` | Items per API page (`max_results`), capped at each endpoint's maximum. |
| `TIMEOUT` | Per-request timeout in seconds. The default is 30. |

```sql
CREATE SECRET uc (TYPE unity_catalog, HOST 'https://adb-1234567890123456.7.azuredatabricks.net',
                  CLIENT_ID '...', CLIENT_SECRET '...');
```

Credentials are read from the secret on every call. They are never written to logs, error messages
or the scan cursor, and nothing is read from environment variables. Responses with `429` and
`502`/`503`/`504` are retried with backoff that honours `Retry-After`. The worker only makes GET
requests (plus the OAuth token exchange).

## Documentation

- **[Orchard: Query Unity Catalog Tables, Grants, Tags and Lineage](https://query.farm/products/orchard/connectors/unity-catalog/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/unity-catalog/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
