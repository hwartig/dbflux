//! Live tests against a real AWS account. Athena has no local emulator in the
//! test stack, so these run only on request:
//!
//! ```text
//! DBFLUX_ATHENA_REGION=eu-central-1 \
//! DBFLUX_ATHENA_OUTPUT_LOCATION=s3://my-bucket/athena-results/ \
//! cargo nextest run -p dbflux_driver_athena --run-ignored all
//! ```
//!
//! Credentials come from the default AWS credential chain.
//! `DBFLUX_ATHENA_WORKGROUP` and `DBFLUX_ATHENA_OUTPUT_LOCATION` are optional.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use dbflux_core::{
    ColumnKind, ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, QueryRequest, Value,
};
use dbflux_driver_athena::AthenaDriver;

fn profile() -> ConnectionProfile {
    let region = std::env::var("DBFLUX_ATHENA_REGION")
        .expect("set DBFLUX_ATHENA_REGION to run the Athena live tests");

    ConnectionProfile::new_with_kind(
        "athena-live",
        DbKind::Athena,
        DbConfig::Athena {
            region,
            profile: None,
            access_key_id: None,
            workgroup: std::env::var("DBFLUX_ATHENA_WORKGROUP")
                .unwrap_or_else(|_| "primary".to_string()),
            catalog: "AwsDataCatalog".to_string(),
            database: None,
            output_location: std::env::var("DBFLUX_ATHENA_OUTPUT_LOCATION").ok(),
        },
    )
}

#[test]
#[ignore = "needs AWS credentials and DBFLUX_ATHENA_REGION"]
fn select_returns_typed_columns_without_the_header_row() {
    let connection = AthenaDriver::new()
        .connect(&profile())
        .expect("connect to Athena");

    let result = connection
        .execute(&QueryRequest::new(
            "SELECT 42 AS answer, 'athena' AS engine, DATE '2026-01-02' AS day;",
        ))
        .expect("run SELECT");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][0], Value::Int(42));
    assert_eq!(result.rows[0][1], Value::Text("athena".to_string()));
    assert_eq!(result.columns[0].kind, ColumnKind::Integer);
    assert_eq!(result.columns[2].kind, ColumnKind::Timestamp);
}

#[test]
#[ignore = "needs AWS credentials and DBFLUX_ATHENA_REGION"]
fn row_limit_truncates_the_result() {
    let connection = AthenaDriver::new()
        .connect(&profile())
        .expect("connect to Athena");

    let result = connection
        .execute(&QueryRequest::new("SELECT n FROM UNNEST(sequence(1, 10)) AS t(n)").with_limit(3))
        .expect("run SELECT");

    assert_eq!(result.rows.len(), 3);
    assert!(result.rows_truncated());
}

#[test]
#[ignore = "needs AWS credentials and DBFLUX_ATHENA_REGION"]
fn invalid_sql_is_a_syntax_error() {
    let connection = AthenaDriver::new()
        .connect(&profile())
        .expect("connect to Athena");

    match connection.execute(&QueryRequest::new("SELEC 1")) {
        Err(DbError::SyntaxError(_)) => {}
        other => panic!("expected a syntax error, got {other:?}"),
    }
}

#[test]
#[ignore = "needs AWS credentials and DBFLUX_ATHENA_REGION"]
fn schema_lists_the_catalog_databases() {
    let connection = AthenaDriver::new()
        .connect(&profile())
        .expect("connect to Athena");

    let databases = connection.list_databases().expect("list databases");

    let names: Vec<&str> = databases
        .iter()
        .map(|database| database.name.as_str())
        .collect();
    assert!(names.is_sorted(), "{names:?}");
}
