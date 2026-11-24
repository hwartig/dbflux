# dbflux_driver_athena

Amazon Athena driver for DBFlux. It runs SQL over data in Amazon S3 through
the Athena API and browses the catalog without running queries.

## Features

- **Query language**: SQL (`QueryLanguage::Sql`), run by the Athena engine of
  the workgroup. `SELECT`, DDL, `INSERT INTO`, CTAS and utility statements
  (`SHOW`, `DESCRIBE`, `EXPLAIN`) run from the editor as written.
- **Authentication**: the same setup as the S3 driver. Use an AWS profile or
  SSO session (auth profile), static access keys (secret key in the keyring),
  or the default AWS credential chain.
- **Connection settings**: region, workgroup, data catalog, default database,
  and an optional `s3://` query result location.
- **Schema browsing**: databases, tables and views of the data catalog through
  `ListDatabases`, `ListTableMetadata` and `GetTableMetadata`. Table details
  show columns, partition keys, table type, location and format.
- **Table browsing**: pagination, sorting and filtering.
- **Results**: typed columns (`ColumnKind` on every column) for charts and
  dashboards; dates, timestamps, integers, floats and decimals are converted.
- **Row limit**: `QueryRequest::limit` stops result paging at the limit and
  marks the result truncated.
- **Cancellation**: cancel calls `StopQueryExecution` for the running queries
  of the connection. Disconnect stops them too. A query whose status polling
  fails is stopped; throttled polls are retried first.
- **Explain**: `EXPLAIN` of a query, or of a bounded read of a table.
- **Connection check**: `GetWorkGroup`, or `ListDatabases` when the policy does
  not allow `athena:GetWorkGroup`.
- **MCP**: registered in the standalone MCP server.
- **Dashboards and saved charts**: `CHART_AUTHORING` is declared.
- **Visual query builder**: `SELECT` generation with Athena pagination syntax
  (`OFFSET` before `LIMIT`).
- **Errors**: service errors and failed executions map to authentication,
  permission, syntax and not-found errors with hints. The detail names the
  region, workgroup, catalog and query execution id, never credentials.

## Limitations

- One statement per execution. No multi-statement scripts, no transactions.
- Cancel stops every running query of the connection, not one query.
- Static access keys need their secret key; without it the connection is
  refused, and the default credential chain is not used in its place.
- No data grid editing: `INSERT`, `UPDATE` and `DELETE` capabilities are not
  declared. Iceberg writes must be typed in the editor.
- No database-enforced read-only execution. A request that requires it is
  refused before it runs, so editor auto-refresh falls back to manual refresh.
- No statement timeout and no query parameters.
- Each query is billed by Athena for the data it scans. A row limit bounds the
  rows DBFlux keeps, not the data the query scans.
- Table browsing with a page offset runs a new query per page.
- No row totals: `count_table` is refused, because Athena bills a `COUNT(*)`
  for the data it scans. The data grid pages without a total and the MCP
  count tool reports the refusal. Run `SELECT COUNT(*)` in the editor.
- A cancel during result paging stops the paging; the finished query is
  already billed.
- `array`, `map`, `row` and `varbinary` values are shown as the text Athena
  returns. A `timestamp with time zone` outside UTC is shown as text.
- Columns are reported as nullable; the catalog has no nullability or keys.
- No endpoint override, so no LocalStack target.
- Live tests need a real AWS account and are not part of CI. Run them with
  `DBFLUX_ATHENA_REGION` set:
  `cargo nextest run -p dbflux_driver_athena --run-ignored all`.
