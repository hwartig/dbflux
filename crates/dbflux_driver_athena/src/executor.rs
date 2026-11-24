//! Runs one statement through Athena's asynchronous query API:
//! `StartQueryExecution`, poll `GetQueryExecution`, page `GetQueryResults`.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use aws_sdk_athena::Client;
use aws_sdk_athena::types::{
    Datum, QueryExecution, QueryExecutionContext, QueryExecutionState, ResultConfiguration,
    ResultSet, StatementType,
};
use dbflux_core::{ColumnMeta, DbError, QueryResult, Row};

use crate::client::{AthenaProfileConfig, runtime};
use crate::error_formatter::{
    ATHENA_ERROR_FORMATTER, classify_execution_failure, classify_query_error,
};
use crate::types::{athena_type_to_column_kind, athena_value, base_type};

const INITIAL_POLL_INTERVAL: Duration = Duration::from_millis(200);
const MAX_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Consecutive retriable poll failures tolerated before the wait gives up.
const MAX_POLL_FAILURES: u32 = 5;

/// Largest page `GetQueryResults` accepts.
const RESULT_PAGE_SIZE: i32 = 1000;

/// Ids of the query executions a connection is waiting on, shared with its
/// cancel handles.
#[derive(Clone, Default)]
pub(crate) struct RunningQueries {
    ids: Arc<Mutex<HashSet<String>>>,
    /// Counts cancel requests, so a query that was still starting when one
    /// arrived can tell it was cancelled.
    cancellations: Arc<AtomicU64>,
}

impl RunningQueries {
    fn track(&self, query_execution_id: &str) -> RunningQueryGuard {
        self.lock().insert(query_execution_id.to_string());

        RunningQueryGuard {
            queries: self.clone(),
            query_execution_id: query_execution_id.to_string(),
        }
    }

    pub(crate) fn snapshot(&self) -> Vec<String> {
        self.lock().iter().cloned().collect()
    }

    fn cancellations(&self) -> u64 {
        self.cancellations.load(Ordering::SeqCst)
    }

    fn cancelled_since(&self, cancellations: u64) -> bool {
        self.cancellations() != cancellations
    }

    fn record_cancellation(&self) {
        self.cancellations.fetch_add(1, Ordering::SeqCst);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.ids.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct RunningQueryGuard {
    queries: RunningQueries,
    query_execution_id: String,
}

impl Drop for RunningQueryGuard {
    fn drop(&mut self) {
        self.queries.lock().remove(&self.query_execution_id);
    }
}

pub(crate) struct AthenaExecutor {
    client: Client,
    config: AthenaProfileConfig,
    running: RunningQueries,
}

impl AthenaExecutor {
    pub(crate) fn new(client: Client, config: AthenaProfileConfig) -> Self {
        Self {
            client,
            config,
            running: RunningQueries::default(),
        }
    }

    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    pub(crate) fn config(&self) -> &AthenaProfileConfig {
        &self.config
    }

    pub(crate) fn running(&self) -> &RunningQueries {
        &self.running
    }

    /// Runs `sql` with `database` as the default for unqualified names (the
    /// catalog's own default when `None`), and keeps at most `row_limit` rows.
    pub(crate) fn run(
        &self,
        sql: &str,
        database: Option<&str>,
        row_limit: Option<u32>,
    ) -> Result<QueryResult, DbError> {
        let started = Instant::now();
        let cancellations = self.running.cancellations();
        let query_execution_id = self.start(sql, database)?;
        let _running = self.running.track(&query_execution_id);

        if self.running.cancelled_since(cancellations) {
            self.stop(&query_execution_id);
            return Err(DbError::Cancelled);
        }

        let execution = self.wait(&query_execution_id)?;
        let has_header_row = matches!(execution.statement_type(), Some(StatementType::Dml));

        self.fetch(
            &query_execution_id,
            has_header_row,
            row_limit,
            cancellations,
            started,
        )
    }

    /// Asks Athena to stop every query this connection is waiting on.
    pub(crate) fn stop_running(&self) -> Result<(), DbError> {
        stop_queries(&self.client, &self.config, &self.running)
    }

    /// Stops one execution that this connection gives up on. A failure is
    /// logged: the caller already reports why it gave up.
    fn stop(&self, query_execution_id: &str) {
        if let Err(error) = stop_execution(&self.client, &self.config, query_execution_id) {
            log::warn!("Athena failed to stop query {query_execution_id}: {error}");
        }
    }

    fn start(&self, sql: &str, database: Option<&str>) -> Result<String, DbError> {
        let context = QueryExecutionContext::builder()
            .catalog(&self.config.catalog)
            .set_database(database.map(str::to_string))
            .build();

        let mut request = self
            .client
            .start_query_execution()
            .query_string(sql)
            .work_group(&self.config.workgroup)
            .query_execution_context(context);

        if let Some(output_location) = &self.config.output_location {
            request = request.result_configuration(
                ResultConfiguration::builder()
                    .output_location(output_location)
                    .build(),
            );
        }

        let output = runtime().block_on(request.send()).map_err(|error| {
            classify_query_error(ATHENA_ERROR_FORMATTER.format_service_error(&error, &self.config))
        })?;

        output
            .query_execution_id()
            .map(str::to_string)
            .ok_or_else(|| DbError::query_failed("Athena returned no query execution id"))
    }

    /// Polls until the execution leaves `QUEUED`/`RUNNING`.
    ///
    /// A throttled or transient poll is retried. When the wait gives up, the
    /// execution is stopped, so no query runs on without a caller.
    fn wait(&self, query_execution_id: &str) -> Result<QueryExecution, DbError> {
        let mut interval = INITIAL_POLL_INTERVAL;
        let mut poll_failures = 0;

        loop {
            let polled = runtime().block_on(
                self.client
                    .get_query_execution()
                    .query_execution_id(query_execution_id)
                    .send(),
            );

            let output = match polled {
                Ok(output) => {
                    poll_failures = 0;
                    output
                }
                Err(error) => {
                    let formatted =
                        ATHENA_ERROR_FORMATTER.format_service_error(&error, &self.config);
                    poll_failures += 1;

                    if formatted.retriable && poll_failures < MAX_POLL_FAILURES {
                        std::thread::sleep(interval);
                        interval = (interval * 2).min(MAX_POLL_INTERVAL);
                        continue;
                    }

                    self.stop(query_execution_id);
                    return Err(classify_query_error(formatted));
                }
            };

            let execution = output.query_execution.ok_or_else(|| {
                DbError::query_failed("Athena returned no query execution status")
            })?;

            match execution.status().and_then(|status| status.state()) {
                Some(QueryExecutionState::Succeeded) => return Ok(execution),
                Some(QueryExecutionState::Cancelled) => return Err(DbError::Cancelled),
                Some(QueryExecutionState::Failed) => {
                    return Err(classify_execution_failure(
                        ATHENA_ERROR_FORMATTER.format_execution_failure(
                            &failure_reason(&execution),
                            query_execution_id,
                            &self.config,
                        ),
                    ));
                }
                _ => {}
            }

            std::thread::sleep(interval);
            interval = (interval * 2).min(MAX_POLL_INTERVAL);
        }
    }

    /// Pages the result of a finished execution. A finished execution cannot
    /// be stopped, so a cancel request ends the paging here.
    fn fetch(
        &self,
        query_execution_id: &str,
        has_header_row: bool,
        row_limit: Option<u32>,
        cancellations: u64,
        started: Instant,
    ) -> Result<QueryResult, DbError> {
        let row_limit = row_limit.map(|limit| limit as usize);
        let mut columns: Vec<ColumnMeta> = Vec::new();
        let mut rows: Vec<Row> = Vec::new();
        let mut update_count = None;
        let mut truncated = false;
        let mut next_token: Option<String> = None;
        let mut first_page = true;

        loop {
            if self.running.cancelled_since(cancellations) {
                return Err(DbError::Cancelled);
            }

            let mut request = self
                .client
                .get_query_results()
                .query_execution_id(query_execution_id)
                .max_results(RESULT_PAGE_SIZE);
            if let Some(token) = &next_token {
                request = request.next_token(token);
            }

            let output = runtime().block_on(request.send()).map_err(|error| {
                classify_query_error(
                    ATHENA_ERROR_FORMATTER.format_service_error(&error, &self.config),
                )
            })?;

            if let Some(result_set) = output.result_set() {
                if first_page {
                    columns = result_columns(result_set);
                    update_count = output
                        .update_count()
                        .and_then(|count| u64::try_from(count).ok());
                }

                let skip = usize::from(
                    first_page && has_header_row && starts_with_header_row(result_set, &columns),
                );
                for row in result_rows(result_set, &columns).into_iter().skip(skip) {
                    if row_limit.is_some_and(|limit| rows.len() >= limit) {
                        truncated = true;
                        break;
                    }
                    rows.push(row);
                }
            }

            first_page = false;
            next_token = output.next_token().map(str::to_string);
            if truncated || next_token.is_none() {
                break;
            }
        }

        let affected_rows = if columns.is_empty() {
            update_count
        } else {
            None
        };
        let mut result = QueryResult::table(columns, rows, affected_rows, started.elapsed());
        result.set_rows_truncated(truncated);
        Ok(result)
    }
}

pub(crate) fn stop_queries(
    client: &Client,
    config: &AthenaProfileConfig,
    running: &RunningQueries,
) -> Result<(), DbError> {
    running.record_cancellation();
    let mut first_error = None;

    for query_execution_id in running.snapshot() {
        if let Err(error) = stop_execution(client, config, &query_execution_id) {
            log::warn!("Athena failed to stop query {query_execution_id}: {error}");
            first_error.get_or_insert(error);
        }
    }

    first_error.map_or(Ok(()), Err)
}

fn stop_execution(
    client: &Client,
    config: &AthenaProfileConfig,
    query_execution_id: &str,
) -> Result<(), DbError> {
    runtime()
        .block_on(
            client
                .stop_query_execution()
                .query_execution_id(query_execution_id)
                .send(),
        )
        .map(|_| ())
        .map_err(|error| {
            classify_query_error(ATHENA_ERROR_FORMATTER.format_service_error(&error, config))
        })
}

fn failure_reason(execution: &QueryExecution) -> String {
    let status = execution.status();

    status
        .and_then(|status| status.athena_error())
        .and_then(|error| error.error_message())
        .or_else(|| status.and_then(|status| status.state_change_reason()))
        .unwrap_or("Athena query failed without a reason")
        .to_string()
}

fn result_columns(result_set: &ResultSet) -> Vec<ColumnMeta> {
    let Some(metadata) = result_set.result_set_metadata() else {
        return Vec::new();
    };

    metadata
        .column_info()
        .iter()
        .map(|column| ColumnMeta {
            name: column.name().to_string(),
            type_name: column.r#type().to_string(),
            kind: athena_type_to_column_kind(column.r#type()),
            nullable: true,
            is_primary_key: false,
        })
        .collect()
}

/// A `SELECT` repeats the column names as the first row of its first page.
fn starts_with_header_row(result_set: &ResultSet, columns: &[ColumnMeta]) -> bool {
    let Some(first) = result_set.rows().first() else {
        return false;
    };
    let cells = first.data();

    cells.len() == columns.len()
        && cells
            .iter()
            .zip(columns)
            .all(|(cell, column)| cell.var_char_value() == Some(column.name.as_str()))
}

fn result_rows(result_set: &ResultSet, columns: &[ColumnMeta]) -> Vec<Row> {
    let base_types: Vec<String> = columns
        .iter()
        .map(|column| base_type(&column.type_name))
        .collect();

    result_set
        .rows()
        .iter()
        .map(|row| {
            let cells = row_cells(row.data(), columns.len());
            base_types
                .iter()
                .enumerate()
                .map(|(index, base_type)| {
                    athena_value(base_type, cells.get(index).copied().flatten())
                })
                .collect()
        })
        .collect()
}

/// Utility statements (`DESCRIBE`, `SHOW PARTITIONS`) return a row as one
/// tab-separated cell, whatever the number of declared columns.
fn row_cells(data: &[Datum], column_count: usize) -> Vec<Option<&str>> {
    if let [only] = data
        && column_count > 1
        && let Some(line) = only.var_char_value()
        && line.contains('\t')
    {
        return line.split('\t').map(|cell| Some(cell.trim())).collect();
    }

    data.iter().map(|cell| cell.var_char_value()).collect()
}

#[cfg(test)]
mod tests {
    use super::{RunningQueries, result_columns, result_rows, starts_with_header_row};
    use aws_sdk_athena::types::{ColumnInfo, Datum, ResultSet, ResultSetMetadata, Row};
    use dbflux_core::{ColumnKind, Value};

    fn column(name: &str, type_name: &str) -> ColumnInfo {
        ColumnInfo::builder()
            .name(name)
            .r#type(type_name)
            .build()
            .expect("column info")
    }

    fn row(cells: &[Option<&str>]) -> Row {
        let mut builder = Row::builder();
        for cell in cells {
            builder = builder.data(
                Datum::builder()
                    .set_var_char_value(cell.map(str::to_string))
                    .build(),
            );
        }
        builder.build()
    }

    fn result_set() -> ResultSet {
        ResultSet::builder()
            .result_set_metadata(
                ResultSetMetadata::builder()
                    .column_info(column("day", "date"))
                    .column_info(column("orders", "bigint"))
                    .column_info(column("note", "varchar"))
                    .build(),
            )
            .rows(row(&[Some("day"), Some("orders"), Some("note")]))
            .rows(row(&[Some("2026-01-02"), Some("7"), None]))
            .build()
    }

    #[test]
    fn result_columns_carry_type_names_and_kinds() {
        let columns = result_columns(&result_set());

        let summary: Vec<_> = columns
            .iter()
            .map(|column| (column.name.as_str(), column.type_name.as_str(), column.kind))
            .collect();
        assert_eq!(
            summary,
            [
                ("day", "date", ColumnKind::Timestamp),
                ("orders", "bigint", ColumnKind::Integer),
                ("note", "varchar", ColumnKind::Text),
            ]
        );
    }

    #[test]
    fn result_rows_are_typed_by_column_and_keep_nulls() {
        let result_set = result_set();
        let columns = result_columns(&result_set);
        let rows = result_rows(&result_set, &columns);

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1][1], Value::Int(7));
        assert_eq!(rows[1][2], Value::Null);
        assert!(matches!(rows[1][0], Value::Date(_)));
    }

    #[test]
    fn header_row_is_detected_only_when_it_repeats_the_column_names() {
        let with_header = result_set();
        let columns = result_columns(&with_header);
        assert!(starts_with_header_row(&with_header, &columns));

        let without_header = ResultSet::builder()
            .result_set_metadata(
                ResultSetMetadata::builder()
                    .column_info(column("tab_name", "varchar"))
                    .build(),
            )
            .rows(row(&[Some("orders")]))
            .build();
        let columns = result_columns(&without_header);
        assert!(!starts_with_header_row(&without_header, &columns));
    }

    #[test]
    fn a_short_row_is_padded_with_nulls() {
        let result_set = ResultSet::builder()
            .result_set_metadata(
                ResultSetMetadata::builder()
                    .column_info(column("a", "bigint"))
                    .column_info(column("b", "bigint"))
                    .build(),
            )
            .rows(row(&[Some("1")]))
            .build();
        let columns = result_columns(&result_set);

        assert_eq!(
            result_rows(&result_set, &columns),
            vec![vec![Value::Int(1), Value::Null]]
        );
    }

    #[test]
    fn a_utility_row_in_one_tab_separated_cell_is_split_into_its_columns() {
        let result_set = ResultSet::builder()
            .result_set_metadata(
                ResultSetMetadata::builder()
                    .column_info(column("col_name", "string"))
                    .column_info(column("data_type", "string"))
                    .column_info(column("comment", "string"))
                    .build(),
            )
            .rows(row(&[Some("id                  \tbigint              \t")]))
            .rows(row(&[Some("# Partition Information")]))
            .build();
        let columns = result_columns(&result_set);

        assert_eq!(
            result_rows(&result_set, &columns),
            vec![
                vec![
                    Value::Text("id".to_string()),
                    Value::Text("bigint".to_string()),
                    Value::Text(String::new()),
                ],
                vec![
                    Value::Text("# Partition Information".to_string()),
                    Value::Null,
                    Value::Null,
                ],
            ]
        );
    }

    #[test]
    fn a_cancel_request_is_visible_to_a_query_that_started_before_it() {
        let running = RunningQueries::default();
        let before = running.cancellations();
        assert!(!running.cancelled_since(before));

        running.clone().record_cancellation();

        assert!(running.cancelled_since(before));
    }

    #[test]
    fn running_queries_forget_an_execution_when_its_guard_drops() {
        let running = RunningQueries::default();

        let guard = running.track("query-1");
        assert_eq!(running.snapshot(), ["query-1".to_string()]);

        drop(guard);
        assert!(running.snapshot().is_empty());
    }
}
