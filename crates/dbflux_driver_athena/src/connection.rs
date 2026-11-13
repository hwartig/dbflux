use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use aws_sdk_athena::Client;
use dbflux_core::{
    Connection, ConnectionExt, DatabaseInfo, DbError, DbKind, DbSchemaInfo, DocumentConnection,
    DriverMetadata, KeyValueConnection, QueryCancelHandle, QueryGenerator, QueryHandle,
    QueryRequest, QueryResult, RelationalConnection, RelationalSchema, SchemaLoadingStrategy,
    SchemaSnapshot, SchemaSnapshotAuthority, SortDirection, SqlDialect, TableBrowseRequest,
    TableInfo, render_semantic_filter_sql,
};

use crate::client::{AthenaProfileConfig, DEFAULT_DATABASE, runtime};
use crate::dialect::ATHENA_DIALECT;
use crate::driver::{ATHENA_METADATA, READ_ONLY_GENERATOR};
use crate::error_formatter::{ATHENA_ERROR_FORMATTER, classify_connection_error};
use crate::executor::{AthenaExecutor, RunningQueries, stop_queries};
use crate::introspection;

pub(crate) struct AthenaConnection {
    executor: AthenaExecutor,
    active_database: RwLock<String>,
}

impl AthenaConnection {
    pub(crate) fn new(client: Client, config: AthenaProfileConfig) -> Self {
        let database = config
            .database
            .clone()
            .unwrap_or_else(|| DEFAULT_DATABASE.to_string());

        Self {
            executor: AthenaExecutor::new(client, config),
            active_database: RwLock::new(database),
        }
    }

    fn current_database(&self) -> String {
        self.active_database
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Checks that the credentials work and the workgroup exists, without
/// running a query.
pub(crate) fn probe_workgroup(
    client: &Client,
    config: &AthenaProfileConfig,
) -> Result<(), DbError> {
    runtime()
        .block_on(client.get_work_group().work_group(&config.workgroup).send())
        .map(|_| ())
        .map_err(|error| {
            classify_connection_error(ATHENA_ERROR_FORMATTER.format_service_error(&error, config))
        })
}

/// Athena runs one statement per execution, so the trailing `;` is dropped.
fn single_statement(sql: &str) -> &str {
    sql.trim()
        .trim_end_matches(|character: char| character == ';' || character.is_whitespace())
}

/// The table browse statement. Athena wants `OFFSET` before `LIMIT`, so the
/// tail comes from the dialect and not from `TableBrowseRequest::build_sql_with`.
fn browse_sql(request: &TableBrowseRequest) -> Result<String, DbError> {
    let mut sql = format!(
        "SELECT {} FROM {}",
        request.select_list_with(&ATHENA_DIALECT),
        request.table.quoted_with(&ATHENA_DIALECT)
    );

    if let Some(filter) = request.semantic_filter.as_ref() {
        sql.push_str(" WHERE ");
        sql.push_str(&render_semantic_filter_sql(filter, &ATHENA_DIALECT)?);
    } else if let Some(filter) = request.filter.as_deref().map(str::trim)
        && !filter.is_empty()
    {
        sql.push_str(" WHERE ");
        sql.push_str(filter);
    }

    if !request.order_by.is_empty() {
        let order_by: Vec<String> = request
            .order_by
            .iter()
            .map(|column| {
                let direction = match column.direction {
                    SortDirection::Ascending => "ASC",
                    SortDirection::Descending => "DESC",
                };
                format!("{} {direction}", column.column.quoted_with(&ATHENA_DIALECT))
            })
            .collect();
        sql.push_str(" ORDER BY ");
        sql.push_str(&order_by.join(", "));
    }

    sql.push(' ');
    sql.push_str(
        &ATHENA_DIALECT
            .limit_offset_clause(request.pagination.limit(), request.pagination.offset()),
    );

    Ok(sql)
}

struct AthenaCancelHandle {
    client: Client,
    config: AthenaProfileConfig,
    running: RunningQueries,
    cancelled: AtomicBool,
}

impl QueryCancelHandle for AthenaCancelHandle {
    fn cancel(&self) -> Result<(), DbError> {
        self.cancelled.store(true, Ordering::SeqCst);
        stop_queries(&self.client, &self.config, &self.running)
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

impl Connection for AthenaConnection {
    fn metadata(&self) -> &DriverMetadata {
        &ATHENA_METADATA
    }

    fn ping(&self) -> Result<(), DbError> {
        probe_workgroup(self.executor.client(), self.executor.config())
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        if request.statement_timeout.is_some() {
            return Err(DbError::NotSupported(
                "Athena queries do not support statement timeouts".to_string(),
            ));
        }
        if !request.params.is_empty() {
            return Err(DbError::NotSupported(
                "Athena queries do not support QueryRequest parameters".to_string(),
            ));
        }
        request.refuse_read_only_enforcement("Athena")?;

        let active_database = self.current_database();
        let database = request.database.as_deref().unwrap_or(&active_database);

        self.executor
            .run(single_statement(&request.sql), database, request.limit)
    }

    fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
        self.cancel_active()
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        self.executor.stop_running()
    }

    fn cancel_handle(&self) -> Arc<dyn QueryCancelHandle> {
        Arc::new(AthenaCancelHandle {
            client: self.executor.client().clone(),
            config: self.executor.config().clone(),
            running: self.executor.running().clone(),
            cancelled: AtomicBool::new(false),
        })
    }

    fn schema_snapshot_authority(&self) -> SchemaSnapshotAuthority {
        SchemaSnapshotAuthority::EnumerationOnly
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        let current = self.current_database();
        let databases = introspection::list_databases(&self.executor, &current)?;

        Ok(SchemaSnapshot::relational(RelationalSchema {
            databases,
            current_database: Some(current),
            schemas: Vec::new(),
            tables: Vec::new(),
            views: Vec::new(),
        }))
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        introspection::list_databases(&self.executor, &self.current_database())
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        introspection::schema_for_database(&self.executor, database)
    }

    fn table_details(
        &self,
        database: &str,
        _schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        introspection::table_details(&self.executor, database, table)
    }

    fn set_active_database(&self, database: Option<&str>) -> Result<(), DbError> {
        if let Some(database) = database {
            *self
                .active_database
                .write()
                .unwrap_or_else(PoisonError::into_inner) = database.to_string();
        }

        Ok(())
    }

    fn active_database(&self) -> Option<String> {
        Some(self.current_database())
    }

    fn kind(&self) -> DbKind {
        DbKind::Athena
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::LazyPerDatabase
    }

    fn browse_table(&self, request: &TableBrowseRequest) -> Result<QueryResult, DbError> {
        let mut query = QueryRequest::new(browse_sql(request)?);
        if let Some(database) = &request.table.schema {
            query = query.with_database(Some(database.clone()));
        }

        self.execute(&query)
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &ATHENA_DIALECT
    }

    fn query_generator(&self) -> Option<&dyn QueryGenerator> {
        Some(&READ_ONLY_GENERATOR)
    }
}

impl RelationalConnection for AthenaConnection {}

impl ConnectionExt for AthenaConnection {
    fn as_relational(&self) -> Option<&dyn RelationalConnection> {
        Some(self)
    }

    fn as_document(&self) -> Option<&dyn DocumentConnection> {
        None
    }

    fn as_keyvalue(&self) -> Option<&dyn KeyValueConnection> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{browse_sql, single_statement};
    use dbflux_core::{OrderByColumn, Pagination, TableBrowseRequest, TableRef};

    fn request() -> TableBrowseRequest {
        TableBrowseRequest::new(TableRef::with_schema("sales", "orders"))
    }

    #[test]
    fn single_statement_drops_the_trailing_semicolon() {
        assert_eq!(single_statement("  SELECT 1;\n"), "SELECT 1");
        assert_eq!(single_statement("SELECT 1 ; ;"), "SELECT 1");
        assert_eq!(single_statement("SELECT ';'"), "SELECT ';'");
    }

    #[test]
    fn browse_sql_qualifies_the_table_with_its_database() {
        let sql = browse_sql(&request()).expect("browse sql");

        assert!(
            sql.starts_with("SELECT * FROM \"sales\".\"orders\""),
            "{sql}"
        );
        assert!(sql.contains(" LIMIT "), "{sql}");
        assert!(!sql.contains("OFFSET"), "{sql}");
    }

    #[test]
    fn browse_sql_writes_offset_before_limit_on_later_pages() {
        let mut request = request();
        request.pagination = Pagination::Offset {
            limit: 50,
            offset: 100,
        };
        request.filter = Some(" total > 10 ".to_string());
        request.order_by = vec![OrderByColumn::desc("day")];

        assert_eq!(
            browse_sql(&request).expect("browse sql"),
            "SELECT * FROM \"sales\".\"orders\" WHERE total > 10 ORDER BY \"day\" DESC OFFSET 100 LIMIT 50"
        );
    }
}
