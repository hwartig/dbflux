use aws_sdk_athena::error::{ProvideErrorMetadata, SdkError};
use dbflux_core::{DbError, FormattedError};

use crate::client::AthenaProfileConfig;

const AUTH_CODES: &[&str] = &[
    "UnrecognizedClientException",
    "InvalidSignatureException",
    "ExpiredTokenException",
    "ExpiredToken",
    "InvalidClientTokenId",
    "IncompleteSignature",
    "MissingAuthenticationToken",
];

const THROTTLE_CODES: &[&str] = &[
    "TooManyRequestsException",
    "ThrottlingException",
    "InternalServerException",
    "ServiceUnavailable",
];

/// Formats Athena API errors and failed query executions into structured
/// messages, and maps them onto the closest `DbError` variant.
pub(crate) struct AthenaErrorFormatter;

pub(crate) static ATHENA_ERROR_FORMATTER: AthenaErrorFormatter = AthenaErrorFormatter;

impl AthenaErrorFormatter {
    pub(crate) fn format_from_code(
        &self,
        code: Option<&str>,
        message: &str,
        config: &AthenaProfileConfig,
    ) -> FormattedError {
        let mut formatted = FormattedError::new(message.to_string());

        if let Some(code) = code {
            formatted = formatted.with_code(code.to_string());
        }

        let hint = match code {
            Some(code) if AUTH_CODES.contains(&code) => Some(
                "Check AWS credentials (static access key, profile, or SSO session) and retry.",
            ),
            Some("AccessDeniedException") => Some(
                "Check IAM permissions for Athena, the Glue Data Catalog, and the S3 buckets that hold the data and the query results.",
            ),
            Some("InvalidRequestException") if mentions_workgroup(message) => {
                Some("Check the workgroup name and the configured region.")
            }
            Some("ResourceNotFoundException" | "MetadataException") => {
                Some("Check the catalog, database and table names, and the configured region.")
            }
            Some(code) if THROTTLE_CODES.contains(&code) => Some(
                "Request was throttled or the service is temporarily unavailable. Retry with backoff.",
            ),
            _ => output_location_hint(message),
        };

        if let Some(hint) = hint {
            formatted = formatted.with_hint(hint);
        }

        if code.is_some_and(|code| THROTTLE_CODES.contains(&code)) {
            formatted = formatted.with_retriable(true);
        }

        formatted.with_detail(config.diagnostic_detail())
    }

    /// Formats a transport failure from the text of its whole error chain.
    fn format_sdk_message(&self, message: &str, config: &AthenaProfileConfig) -> FormattedError {
        let lower = message.to_lowercase();

        let formatted = if lower.contains("credential") || lower.contains("token") {
            FormattedError::new(format!(
                "AWS credentials were not found or are invalid ({message})"
            ))
            .with_hint(
                "Configure credentials via a static access key, an AWS profile, or SSO login.",
            )
        } else if lower.contains("timed out") || lower.contains("timeout") {
            FormattedError::new(format!("Connection to Athena timed out ({message})"))
                .with_hint("Check network connectivity and the configured region.")
                .with_retriable(true)
        } else if lower.contains("dispatch") {
            FormattedError::new(message.to_string())
                .with_hint("Check network connectivity and the configured region, then retry.")
                .with_retriable(true)
        } else {
            FormattedError::new(message.to_string())
        };

        formatted.with_detail(config.diagnostic_detail())
    }

    /// Formats any Athena SDK error: the service-reported code and message
    /// when there is one, the SDK's transport message otherwise.
    pub(crate) fn format_service_error<E>(
        &self,
        error: &SdkError<E>,
        config: &AthenaProfileConfig,
    ) -> FormattedError
    where
        E: ProvideErrorMetadata + std::error::Error + 'static,
    {
        if let Some(service_error) = error.as_service_error() {
            let message = service_error.message().unwrap_or("Athena service error");
            return self.format_from_code(service_error.code(), message, config);
        }

        self.format_sdk_message(&error_chain(error), config)
    }

    /// Formats the reason a query execution ended in the `FAILED` state.
    pub(crate) fn format_execution_failure(
        &self,
        reason: &str,
        query_execution_id: &str,
        config: &AthenaProfileConfig,
    ) -> FormattedError {
        let mut formatted = FormattedError::new(reason.to_string()).with_detail(format!(
            "query_execution_id={query_execution_id}, {}",
            config.diagnostic_detail()
        ));

        if let Some(hint) = output_location_hint(reason) {
            formatted = formatted.with_hint(hint);
        }

        formatted
    }
}

/// Joins an error with its sources. `SdkError` itself says only
/// `dispatch failure`; the missing credentials, DNS or TLS cause is a source.
fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    const MAX_SOURCE_DEPTH: usize = 16;

    let mut parts = vec![error.to_string()];
    let mut source = error.source();

    while let Some(cause) = source
        && parts.len() <= MAX_SOURCE_DEPTH
    {
        parts.push(cause.to_string());
        source = cause.source();
    }

    parts.join(": ")
}

fn mentions_workgroup(message: &str) -> bool {
    let lower = message.to_lowercase();
    lower.contains("workgroup") || lower.contains("work group")
}

fn output_location_hint(message: &str) -> Option<&'static str> {
    message.to_lowercase().contains("output location").then_some(
        "Set Query Result Location on the connection, or configure a result location on the workgroup.",
    )
}

/// Maps a formatted error from connect, test or ping.
pub(crate) fn classify_connection_error(formatted: FormattedError) -> DbError {
    match formatted.code.as_deref() {
        Some(code) if AUTH_CODES.contains(&code) => DbError::AuthFailed(formatted),
        Some("AccessDeniedException") => DbError::PermissionDenied(formatted),
        _ => DbError::ConnectionFailed(formatted),
    }
}

/// Maps a formatted error from an API call on an established connection.
pub(crate) fn classify_query_error(formatted: FormattedError) -> DbError {
    match formatted.code.as_deref() {
        Some(code) if AUTH_CODES.contains(&code) => DbError::AuthFailed(formatted),
        Some("AccessDeniedException") => DbError::PermissionDenied(formatted),
        Some("ResourceNotFoundException" | "MetadataException") => {
            DbError::ObjectNotFound(formatted)
        }
        Some("InvalidRequestException") if is_syntax_error(&formatted.message.to_uppercase()) => {
            DbError::SyntaxError(formatted)
        }
        _ => DbError::QueryFailed(formatted),
    }
}

/// Maps the failure reason of a query execution. Athena reports the engine's
/// error class as a prefix of the reason (`SYNTAX_ERROR: line 1:8: ...`).
pub(crate) fn classify_execution_failure(formatted: FormattedError) -> DbError {
    let reason = formatted.message.to_uppercase();

    if is_syntax_error(&reason) {
        if is_missing_object(&reason) {
            return DbError::ObjectNotFound(formatted);
        }
        return DbError::SyntaxError(formatted);
    }

    if is_missing_object(&reason) {
        return DbError::ObjectNotFound(formatted);
    }

    if reason.contains("ACCESS DENIED")
        || reason.contains("ACCESSDENIED")
        || reason.contains("NOT AUTHORIZED")
        || reason.contains("INSUFFICIENT PERMISSIONS")
        || reason.contains("PERMISSION_DENIED")
    {
        return DbError::PermissionDenied(formatted);
    }

    DbError::QueryFailed(formatted)
}

/// Parser text in an uppercased message. Athena rejects a statement it cannot
/// parse at submit, and reports the engine's `SYNTAX_ERROR` on the execution.
fn is_syntax_error(reason: &str) -> bool {
    reason.contains("SYNTAX_ERROR")
        || reason.contains("MISMATCHED INPUT")
        || reason.contains("EXTRANEOUS INPUT")
        || reason.contains("NO VIABLE ALTERNATIVE")
}

/// Athena reports a missing table, schema or column as a `SYNTAX_ERROR`.
fn is_missing_object(reason: &str) -> bool {
    reason.contains("TABLE_NOT_FOUND")
        || reason.contains("SCHEMA_NOT_FOUND")
        || reason.contains("COLUMN_NOT_FOUND")
        || reason.contains("DOES NOT EXIST")
        || reason.contains("CANNOT BE RESOLVED")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> AthenaProfileConfig {
        AthenaProfileConfig {
            region: "us-east-1".to_string(),
            profile: None,
            access_key_id: None,
            workgroup: "primary".to_string(),
            catalog: "AwsDataCatalog".to_string(),
            database: None,
            output_location: None,
        }
    }

    fn failure(reason: &str) -> DbError {
        classify_execution_failure(ATHENA_ERROR_FORMATTER.format_execution_failure(
            reason,
            "query-1",
            &config(),
        ))
    }

    #[test]
    fn expired_token_is_an_auth_failure_with_a_hint() {
        let formatted = ATHENA_ERROR_FORMATTER.format_from_code(
            Some("ExpiredTokenException"),
            "The security token included in the request is expired",
            &config(),
        );

        match classify_connection_error(formatted) {
            DbError::AuthFailed(details) => {
                assert!(details.hint.unwrap_or_default().contains("credentials"));
            }
            other => panic!("expected AuthFailed, got {other:?}"),
        }
    }

    #[test]
    fn access_denied_is_a_permission_error() {
        let formatted = ATHENA_ERROR_FORMATTER.format_from_code(
            Some("AccessDeniedException"),
            "User is not authorized to perform athena:GetWorkGroup",
            &config(),
        );

        assert!(matches!(
            classify_query_error(formatted),
            DbError::PermissionDenied(_)
        ));
    }

    #[test]
    fn throttling_is_retriable() {
        let formatted = ATHENA_ERROR_FORMATTER.format_from_code(
            Some("TooManyRequestsException"),
            "Rate exceeded",
            &config(),
        );

        assert!(formatted.retriable);
    }

    #[test]
    fn detail_names_region_workgroup_and_catalog_only() {
        let formatted = ATHENA_ERROR_FORMATTER.format_from_code(Some("X"), "failure", &config());

        assert_eq!(
            formatted.detail.as_deref(),
            Some("region=us-east-1, workgroup=primary, catalog=AwsDataCatalog")
        );
    }

    #[test]
    fn missing_output_location_gets_a_hint() {
        let formatted = ATHENA_ERROR_FORMATTER.format_from_code(
            Some("InvalidRequestException"),
            "No output location provided. An output location is required.",
            &config(),
        );

        assert!(
            formatted
                .hint
                .unwrap_or_default()
                .contains("Query Result Location")
        );
    }

    #[derive(Debug)]
    struct Layered(&'static str, Option<Box<Layered>>);

    impl std::fmt::Display for Layered {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(self.0)
        }
    }

    impl std::error::Error for Layered {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.1
                .as_deref()
                .map(|cause| cause as &(dyn std::error::Error + 'static))
        }
    }

    #[test]
    fn error_chain_joins_an_error_with_its_sources() {
        let error = Layered(
            "dispatch failure",
            Some(Box::new(Layered(
                "other",
                Some(Box::new(Layered("failed to load credentials", None))),
            ))),
        );

        assert_eq!(
            error_chain(&error),
            "dispatch failure: other: failed to load credentials"
        );
    }

    #[test]
    fn a_dispatch_failure_caused_by_credentials_is_not_transient() {
        let formatted = ATHENA_ERROR_FORMATTER.format_sdk_message(
            "dispatch failure: other: failed to load credentials",
            &config(),
        );

        assert!(formatted.message.contains("AWS credentials"));
        assert!(formatted.message.contains("failed to load credentials"));
        assert!(!formatted.retriable);
    }

    #[test]
    fn a_dispatch_failure_keeps_its_network_cause_and_is_retriable() {
        let formatted = ATHENA_ERROR_FORMATTER.format_sdk_message(
            "dispatch failure: io error: dns error: failed to lookup address information",
            &config(),
        );

        assert!(formatted.message.contains("dns error"));
        assert!(formatted.retriable);
    }

    #[test]
    fn syntax_error_reason_is_a_syntax_error() {
        assert!(matches!(
            failure("SYNTAX_ERROR: line 1:8: mismatched input 'FORM'"),
            DbError::SyntaxError(_)
        ));
    }

    #[test]
    fn a_statement_rejected_at_submit_by_the_parser_is_a_syntax_error() {
        let rejected = |message: &str| {
            classify_query_error(ATHENA_ERROR_FORMATTER.format_from_code(
                Some("InvalidRequestException"),
                message,
                &config(),
            ))
        };

        assert!(matches!(
            rejected("line 1:1: mismatched input 'SELEC'. Expecting: 'SELECT'"),
            DbError::SyntaxError(_)
        ));
        assert!(matches!(
            rejected("WorkGroup analytics is not found"),
            DbError::QueryFailed(_)
        ));
    }

    #[test]
    fn missing_table_reason_is_object_not_found() {
        assert!(matches!(
            failure(
                "TABLE_NOT_FOUND: line 1:15: Table 'awsdatacatalog.sales.orders' does not exist"
            ),
            DbError::ObjectNotFound(_)
        ));
        assert!(matches!(
            failure("SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved"),
            DbError::ObjectNotFound(_)
        ));
    }

    #[test]
    fn s3_access_denied_reason_is_a_permission_error() {
        assert!(matches!(
            failure("Access Denied (Service: Amazon S3; Status Code: 403)"),
            DbError::PermissionDenied(_)
        ));
    }

    #[test]
    fn other_reasons_are_query_failures_naming_the_execution() {
        match failure("GENERIC_INTERNAL_ERROR: something broke") {
            DbError::QueryFailed(details) => {
                assert!(
                    details
                        .detail
                        .unwrap_or_default()
                        .contains("query_execution_id=query-1")
                );
            }
            other => panic!("expected QueryFailed, got {other:?}"),
        }
    }
}
