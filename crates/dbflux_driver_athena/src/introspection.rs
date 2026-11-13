//! Schema browsing through the Athena catalog API (`ListDatabases`,
//! `ListTableMetadata`, `GetTableMetadata`), which reads the Glue Data
//! Catalog without running a query.

use aws_sdk_athena::types::{Column, TableMetadata};
use dbflux_core::{
    CollectionPresentation, ColumnInfo, DatabaseInfo, DbError, DbSchemaInfo, TableInfo,
    TableStorageHint, ViewInfo,
};

use crate::client::runtime;
use crate::error_formatter::{ATHENA_ERROR_FORMATTER, classify_query_error};
use crate::executor::AthenaExecutor;

const VIEW_TABLE_TYPE: &str = "VIRTUAL_VIEW";

/// Table parameters shown as storage hints, with their labels.
const PARAMETER_HINTS: &[(&str, &str)] = &[
    ("location", "Location"),
    ("classification", "Classification"),
    ("inputformat", "Input Format"),
    ("serde.serialization.lib", "SerDe"),
    ("table_type", "Table Format"),
];

pub(crate) fn list_databases(
    executor: &AthenaExecutor,
    current: Option<&str>,
) -> Result<Vec<DatabaseInfo>, DbError> {
    let config = executor.config();
    let mut databases = Vec::new();
    let mut next_token: Option<String> = None;

    loop {
        let mut request = executor
            .client()
            .list_databases()
            .catalog_name(&config.catalog);
        if let Some(token) = &next_token {
            request = request.next_token(token);
        }

        let output = runtime().block_on(request.send()).map_err(|error| {
            classify_query_error(ATHENA_ERROR_FORMATTER.format_service_error(&error, config))
        })?;

        databases.extend(output.database_list().iter().map(|database| DatabaseInfo {
            name: database.name().to_string(),
            is_current: current == Some(database.name()),
        }));

        next_token = output.next_token().map(str::to_string);
        if next_token.is_none() {
            break;
        }
    }

    databases.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(databases)
}

pub(crate) fn schema_for_database(
    executor: &AthenaExecutor,
    database: &str,
) -> Result<DbSchemaInfo, DbError> {
    let config = executor.config();
    let mut tables = Vec::new();
    let mut views = Vec::new();
    let mut next_token: Option<String> = None;

    loop {
        let mut request = executor
            .client()
            .list_table_metadata()
            .catalog_name(&config.catalog)
            .database_name(database);
        if let Some(token) = &next_token {
            request = request.next_token(token);
        }

        let output = runtime().block_on(request.send()).map_err(|error| {
            classify_query_error(ATHENA_ERROR_FORMATTER.format_service_error(&error, config))
        })?;

        for table in output.table_metadata_list() {
            if is_view(table) {
                views.push(ViewInfo {
                    name: table.name().to_string(),
                    schema: Some(database.to_string()),
                });
            } else {
                tables.push(shallow_table(database, table.name()));
            }
        }

        next_token = output.next_token().map(str::to_string);
        if next_token.is_none() {
            break;
        }
    }

    tables.sort_by(|left, right| left.name.cmp(&right.name));
    views.sort_by(|left, right| left.name.cmp(&right.name));

    Ok(DbSchemaInfo {
        name: database.to_string(),
        tables,
        views,
        custom_types: None,
    })
}

pub(crate) fn table_details(
    executor: &AthenaExecutor,
    database: &str,
    table: &str,
) -> Result<TableInfo, DbError> {
    let config = executor.config();

    let output = runtime()
        .block_on(
            executor
                .client()
                .get_table_metadata()
                .catalog_name(&config.catalog)
                .database_name(database)
                .table_name(table)
                .send(),
        )
        .map_err(|error| {
            classify_query_error(ATHENA_ERROR_FORMATTER.format_service_error(&error, config))
        })?;

    let metadata = output.table_metadata().ok_or_else(|| {
        DbError::ObjectNotFound(format!("Athena table {database}.{table} was not found").into())
    })?;

    Ok(detailed_table(database, metadata))
}

fn is_view(table: &TableMetadata) -> bool {
    table.table_type() == Some(VIEW_TABLE_TYPE)
}

fn shallow_table(database: &str, name: &str) -> TableInfo {
    TableInfo {
        name: name.to_string(),
        schema: Some(database.to_string()),
        columns: None,
        indexes: None,
        foreign_keys: None,
        constraints: None,
        sample_fields: None,
        presentation: CollectionPresentation::DataGrid,
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

/// Partition keys are queryable columns, so they are listed after the data
/// columns the way `SELECT *` returns them.
fn detailed_table(database: &str, metadata: &TableMetadata) -> TableInfo {
    let columns = metadata
        .columns()
        .iter()
        .chain(metadata.partition_keys())
        .map(column_info)
        .collect();

    TableInfo {
        columns: Some(columns),
        storage_hints: Some(storage_hints(metadata)),
        ..shallow_table(database, metadata.name())
    }
}

fn column_info(column: &Column) -> ColumnInfo {
    ColumnInfo {
        name: column.name().to_string(),
        type_name: column.r#type().unwrap_or("unknown").to_string(),
        nullable: true,
        is_primary_key: false,
        default_value: None,
        enum_values: None,
    }
}

fn storage_hints(metadata: &TableMetadata) -> Vec<TableStorageHint> {
    let mut hints = Vec::new();

    if let Some(table_type) = metadata.table_type().filter(|value| !value.is_empty()) {
        hints.push(TableStorageHint {
            label: "Table Type".to_string(),
            columns: Vec::new(),
            detail: Some(table_type.to_string()),
        });
    }

    let partition_keys: Vec<String> = metadata
        .partition_keys()
        .iter()
        .map(|column| column.name().to_string())
        .collect();
    if !partition_keys.is_empty() {
        hints.push(TableStorageHint {
            label: "Partition Keys".to_string(),
            columns: partition_keys,
            detail: None,
        });
    }

    if let Some(parameters) = metadata.parameters() {
        for (key, label) in PARAMETER_HINTS {
            if let Some(value) = parameters.get(*key).filter(|value| !value.is_empty()) {
                hints.push(TableStorageHint {
                    label: (*label).to_string(),
                    columns: Vec::new(),
                    detail: Some(value.clone()),
                });
            }
        }
    }

    hints
}

#[cfg(test)]
mod tests {
    use super::{detailed_table, is_view};
    use aws_sdk_athena::types::{Column, TableMetadata};

    fn column(name: &str, type_name: &str) -> Column {
        Column::builder()
            .name(name)
            .r#type(type_name)
            .build()
            .expect("column")
    }

    fn table(table_type: &str) -> TableMetadata {
        TableMetadata::builder()
            .name("orders")
            .table_type(table_type)
            .columns(column("id", "bigint"))
            .columns(column("total", "decimal(10,2)"))
            .partition_keys(column("day", "date"))
            .parameters("location", "s3://lake/orders/")
            .parameters("classification", "parquet")
            .parameters("unrelated", "ignored")
            .build()
            .expect("table metadata")
    }

    #[test]
    fn views_are_recognized_by_table_type() {
        assert!(is_view(&table("VIRTUAL_VIEW")));
        assert!(!is_view(&table("EXTERNAL_TABLE")));
    }

    #[test]
    fn details_list_partition_keys_after_data_columns() {
        let details = detailed_table("sales", &table("EXTERNAL_TABLE"));

        assert_eq!(details.schema.as_deref(), Some("sales"));
        let columns: Vec<_> = details
            .columns
            .expect("columns")
            .into_iter()
            .map(|column| (column.name, column.type_name))
            .collect();
        assert_eq!(
            columns,
            [
                ("id".to_string(), "bigint".to_string()),
                ("total".to_string(), "decimal(10,2)".to_string()),
                ("day".to_string(), "date".to_string()),
            ]
        );
    }

    #[test]
    fn storage_hints_name_type_partitions_and_location() {
        let hints = detailed_table("sales", &table("EXTERNAL_TABLE"))
            .storage_hints
            .expect("storage hints");

        let labels: Vec<_> = hints.iter().map(|hint| hint.label.as_str()).collect();
        assert_eq!(
            labels,
            ["Table Type", "Partition Keys", "Location", "Classification"]
        );
        assert_eq!(hints[1].columns, ["day".to_string()]);
        assert_eq!(hints[2].detail.as_deref(), Some("s3://lake/orders/"));
    }
}
