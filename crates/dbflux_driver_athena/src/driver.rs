use std::collections::HashMap;
use std::sync::LazyLock;

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    Connection, ConnectionProfile, DatabaseCategory, DbConfig, DbDriver, DbError, DbKind,
    DeploymentClass, DriverCapabilities, DriverFormDef, DriverKey, DriverMetadata, FormFieldKind,
    FormSection, FormSectionIcon, FormTab, FormValues, GeneratedQuery, Icon, MutationCategory,
    MutationRequest, OrderByMode, PaginationStyle, PlaceholderStyle, QueryCapabilities,
    QueryGenError, QueryGenerator, QueryLanguage, ReadTemplateRequest, SelectQuery,
    SqlMutationGenerator, SyntaxInfo, TransferFamily, VisualQuerySpec, WhereOperator, field,
    field_required, with_default, with_help,
};

use crate::client::{
    DEFAULT_CATALOG, DEFAULT_WORKGROUP, build_client, ensure_output_location,
    ensure_single_credential_source, profile_config,
};
use crate::connection::{AthenaConnection, probe_connection};
use crate::dialect::ATHENA_DIALECT;

pub static ATHENA_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "athena".into(),
    display_name: "Amazon Athena".into(),
    description: "Serverless SQL over data in Amazon S3".into(),
    category: DatabaseCategory::Relational,
    transfer_family: TransferFamily::Incompatible,
    deployment_class: Some(DeploymentClass::CloudManaged),
    query_language: QueryLanguage::Sql,
    capabilities: DriverCapabilities::from_bits_truncate(
        DriverCapabilities::MULTIPLE_DATABASES.bits()
            | DriverCapabilities::AUTHENTICATION.bits()
            | DriverCapabilities::QUERY_CANCELLATION.bits()
            | DriverCapabilities::VIEWS.bits()
            | DriverCapabilities::PAGINATION.bits()
            | DriverCapabilities::SORTING.bits()
            | DriverCapabilities::FILTERING.bits()
            | DriverCapabilities::CHART_AUTHORING.bits()
            | DriverCapabilities::EXPORT_CSV.bits()
            | DriverCapabilities::EXPORT_JSON.bits()
            | DriverCapabilities::REQUEST_ROW_LIMIT.bits(),
    ),
    default_port: None,
    uri_scheme: "athena".into(),
    icon: Icon::Database,
    syntax: Some(SyntaxInfo {
        identifier_quote: '"',
        string_quote: '\'',
        placeholder_style: PlaceholderStyle::QuestionMark,
        supports_schemas: false,
        default_schema: None,
        case_sensitive_identifiers: false,
        misreads_unknown_quoted_identifiers: false,
    }),
    query: Some(QueryCapabilities {
        pagination: vec![PaginationStyle::Offset],
        where_operators: vec![
            WhereOperator::Eq,
            WhereOperator::Ne,
            WhereOperator::Gt,
            WhereOperator::Gte,
            WhereOperator::Lt,
            WhereOperator::Lte,
            WhereOperator::Like,
            WhereOperator::Null,
            WhereOperator::In,
            WhereOperator::NotIn,
            WhereOperator::And,
            WhereOperator::Or,
            WhereOperator::Not,
        ],
        supports_order_by: true,
        order_by_mode: OrderByMode::AnyColumns,
        supports_group_by: true,
        supports_having: true,
        supports_distinct: true,
        supports_limit: true,
        supports_offset: true,
        supports_joins: true,
        supports_subqueries: true,
        supports_union: true,
        supports_intersect: true,
        supports_except: true,
        supports_case_expressions: true,
        supports_window_functions: true,
        supports_ctes: true,
        supports_explain: true,
        max_query_parameters: 0,
        max_order_by_columns: 0,
        max_group_by_columns: 0,
    }),
    mutation: None,
    ddl: None,
    transactions: None,
    limits: None,
    ssl_modes: None,
    ssl_cert_fields: None,
    classification_override: None,
    default_chunk_size: None,
    supports_lock_timeout: false,
    editor_profile: None,
});

/// The AWS section is the S3 driver's: region, auth profile, or static keys.
pub static ATHENA_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![
            FormSection {
                title: "AWS".into(),
                icon: Some(FormSectionIcon::Cloud),
                fields: vec![
                    field_required("region", "Region", FormFieldKind::Text, "us-east-1"),
                    field(
                        "profile",
                        "Profile",
                        FormFieldKind::AuthProfileRef { provider_id: None },
                        "",
                    ),
                    field(
                        "access_key_id",
                        "Access Key ID",
                        FormFieldKind::Text,
                        "optional — leave blank when a profile is set, or to use the default AWS credential chain",
                    ),
                    field("password", "Secret Access Key", FormFieldKind::Password, ""),
                ],
            },
            FormSection {
                title: "Athena".into(),
                icon: Some(FormSectionIcon::Database),
                fields: vec![
                    with_default(
                        field_required(
                            "workgroup",
                            "Workgroup",
                            FormFieldKind::Text,
                            DEFAULT_WORKGROUP,
                        ),
                        DEFAULT_WORKGROUP,
                    ),
                    with_default(
                        field_required(
                            "catalog",
                            "Data Catalog",
                            FormFieldKind::Text,
                            DEFAULT_CATALOG,
                        ),
                        DEFAULT_CATALOG,
                    ),
                    field(
                        "database",
                        "Default Database",
                        FormFieldKind::Text,
                        "default",
                    ),
                    with_help(
                        field(
                            "output_location",
                            "Query Result Location",
                            FormFieldKind::Text,
                            "s3://my-bucket/athena-results/",
                        ),
                        "Leave blank when the workgroup sets a result location or uses managed query results",
                    ),
                ],
            },
        ],
    }],
});

pub struct AthenaDriver;

impl AthenaDriver {
    pub fn new() -> Self {
        Self
    }
}

impl Default for AthenaDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl DbDriver for AthenaDriver {
    fn kind(&self) -> DbKind {
        DbKind::Athena
    }

    fn metadata(&self) -> &DriverMetadata {
        &ATHENA_METADATA
    }

    fn picker_hint(&self) -> String {
        "Athena, Glue Data Catalog".to_string()
    }

    fn form_definition(&self) -> &DriverFormDef {
        &ATHENA_FORM
    }

    fn driver_key(&self) -> DriverKey {
        "builtin:athena".into()
    }

    fn secret_field_label(&self, _values: &FormValues) -> Option<String> {
        Some("Secret Access Key".to_string())
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let region = trimmed_optional(values, "region")
            .ok_or_else(|| DbError::InvalidProfile("AWS Region is required".to_string()))?;
        let profile = trimmed_optional(values, "profile");
        let access_key_id = trimmed_optional(values, "access_key_id");
        ensure_single_credential_source(profile.as_deref(), access_key_id.as_deref())?;
        let output_location = trimmed_optional(values, "output_location");
        ensure_output_location(output_location.as_deref())?;

        Ok(DbConfig::Athena {
            region,
            profile,
            access_key_id,
            workgroup: trimmed_optional(values, "workgroup")
                .unwrap_or_else(|| DEFAULT_WORKGROUP.to_string()),
            catalog: trimmed_optional(values, "catalog")
                .unwrap_or_else(|| DEFAULT_CATALOG.to_string()),
            database: trimmed_optional(values, "database"),
            output_location,
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        let DbConfig::Athena {
            region,
            profile,
            access_key_id,
            workgroup,
            catalog,
            database,
            output_location,
        } = config
        else {
            return HashMap::new();
        };

        [
            ("region", region.clone()),
            ("profile", profile.clone().unwrap_or_default()),
            ("access_key_id", access_key_id.clone().unwrap_or_default()),
            ("workgroup", workgroup.clone()),
            ("catalog", catalog.clone()),
            ("database", database.clone().unwrap_or_default()),
            (
                "output_location",
                output_location.clone().unwrap_or_default(),
            ),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        let config = profile_config(&profile.config)?;
        let client = build_client(&config, password)?;
        probe_connection(&client, &config)?;

        Ok(Box::new(AthenaConnection::new(client, config)))
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        let config = profile_config(&profile.config)?;
        let client = build_client(&config, None)?;

        probe_connection(&client, &config)
    }
}

fn trimmed_optional(values: &FormValues, id: &str) -> Option<String> {
    values
        .get(id)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

/// Read templates and visual `SELECT`s only. The data grid does not edit
/// Athena tables; statements typed in the editor run as written.
pub(crate) struct ReadOnlyAthenaGenerator {
    inner: SqlMutationGenerator,
}

impl ReadOnlyAthenaGenerator {
    const fn new() -> Self {
        Self {
            inner: SqlMutationGenerator::new(&ATHENA_DIALECT),
        }
    }
}

impl QueryGenerator for ReadOnlyAthenaGenerator {
    fn supported_categories(&self) -> &'static [MutationCategory] {
        &[]
    }

    fn generate_mutation(&self, _mutation: &MutationRequest) -> Option<GeneratedQuery> {
        None
    }

    fn generate_read_template(&self, request: &ReadTemplateRequest<'_>) -> Option<GeneratedQuery> {
        self.inner.generate_read_template(request)
    }

    fn generate_select(
        &self,
        spec: &VisualQuerySpec,
    ) -> Result<Option<SelectQuery>, QueryGenError> {
        self.inner.generate_select(spec).map(|query| {
            query.map(|query| SelectQuery {
                sql: query.materialize_for_editor(&ATHENA_DIALECT),
                params: Vec::new(),
            })
        })
    }

    fn materialize_select_for_editor(&self, query: &SelectQuery) -> String {
        query.sql.clone()
    }
}

pub(crate) static READ_ONLY_GENERATOR: ReadOnlyAthenaGenerator = ReadOnlyAthenaGenerator::new();

#[cfg(test)]
mod tests {
    use super::{ATHENA_FORM, ATHENA_METADATA, AthenaDriver, READ_ONLY_GENERATOR};
    use dbflux_core::{
        DatabaseCategory, DbConfig, DbDriver, DbError, DbKind, DriverCapabilities, FormFieldKind,
        FormValues, QueryGenerator, QueryLanguage,
    };

    fn form_values(pairs: &[(&str, &str)]) -> FormValues {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn metadata_declares_relational_sql_with_chart_authoring() {
        assert_eq!(ATHENA_METADATA.id, "athena");
        assert_eq!(ATHENA_METADATA.category, DatabaseCategory::Relational);
        assert_eq!(ATHENA_METADATA.query_language, QueryLanguage::Sql);

        for capability in [
            DriverCapabilities::MULTIPLE_DATABASES,
            DriverCapabilities::QUERY_CANCELLATION,
            DriverCapabilities::CHART_AUTHORING,
            DriverCapabilities::REQUEST_ROW_LIMIT,
            DriverCapabilities::PAGINATION,
        ] {
            assert!(ATHENA_METADATA.capabilities.contains(capability));
        }
    }

    #[test]
    fn metadata_has_no_mutation_or_transaction_contract() {
        for capability in [
            DriverCapabilities::INSERT,
            DriverCapabilities::UPDATE,
            DriverCapabilities::DELETE,
            DriverCapabilities::TRANSACTIONS,
            DriverCapabilities::PREPARED_STATEMENTS,
            DriverCapabilities::MULTI_STATEMENT,
            DriverCapabilities::QUERY_TIMEOUT,
        ] {
            assert!(!ATHENA_METADATA.capabilities.contains(capability));
        }
        assert!(ATHENA_METADATA.mutation.is_none());
        assert!(ATHENA_METADATA.transactions.is_none());
        assert!(!ATHENA_METADATA.enforces_read_only());
        assert!(READ_ONLY_GENERATOR.supported_categories().is_empty());
    }

    #[test]
    fn driver_uses_builtin_key_and_kind() {
        let driver = AthenaDriver::new();

        assert_eq!(driver.kind(), DbKind::Athena);
        assert_eq!(driver.driver_key(), "builtin:athena");
        assert_eq!(
            driver.secret_field_label(&FormValues::new()),
            Some("Secret Access Key".to_string())
        );
    }

    #[test]
    fn aws_section_matches_the_s3_credential_fields() {
        let aws_section = ATHENA_FORM
            .tabs
            .iter()
            .flat_map(|tab| tab.sections.iter())
            .find(|section| section.title == "AWS")
            .expect("AWS section");

        let field_ids: Vec<&str> = aws_section
            .fields
            .iter()
            .map(|field| field.id.as_str())
            .collect();
        assert_eq!(
            field_ids,
            ["region", "profile", "access_key_id", "password"]
        );
        assert_eq!(
            aws_section.fields[1].kind,
            FormFieldKind::AuthProfileRef { provider_id: None }
        );
        assert_eq!(aws_section.fields[3].kind, FormFieldKind::Password);
    }

    #[test]
    fn build_config_requires_region() {
        match AthenaDriver::new().build_config(&form_values(&[])) {
            Err(DbError::InvalidProfile(message)) => {
                assert!(message.to_lowercase().contains("region"));
            }
            other => panic!("expected InvalidProfile, got {other:?}"),
        }
    }

    #[test]
    fn build_config_trims_and_defaults_optional_fields() {
        let config = AthenaDriver::new()
            .build_config(&form_values(&[("region", "  eu-west-1 ")]))
            .expect("valid config");

        let DbConfig::Athena {
            region,
            profile,
            access_key_id,
            workgroup,
            catalog,
            database,
            output_location,
        } = config
        else {
            panic!("expected DbConfig::Athena, got {config:?}");
        };
        assert_eq!(region, "eu-west-1");
        assert_eq!(profile, None);
        assert_eq!(access_key_id, None);
        assert_eq!(workgroup, "primary");
        assert_eq!(catalog, "AwsDataCatalog");
        assert_eq!(database, None);
        assert_eq!(output_location, None);
    }

    #[test]
    fn build_config_rejects_profile_with_static_keys() {
        let values = form_values(&[
            ("region", "us-east-1"),
            ("profile", "sso"),
            ("access_key_id", "AKIAEXAMPLE"),
        ]);

        assert!(matches!(
            AthenaDriver::new().build_config(&values),
            Err(DbError::InvalidProfile(_))
        ));
    }

    #[test]
    fn build_config_rejects_a_result_location_outside_s3() {
        let values = form_values(&[("region", "us-east-1"), ("output_location", "/tmp/results")]);

        assert!(matches!(
            AthenaDriver::new().build_config(&values),
            Err(DbError::InvalidProfile(_))
        ));
    }

    #[test]
    fn build_config_then_extract_values_round_trips() {
        let driver = AthenaDriver::new();
        let original = form_values(&[
            ("region", "eu-central-1"),
            ("profile", "analytics-sso"),
            ("access_key_id", ""),
            ("workgroup", "analytics"),
            ("catalog", "lake"),
            ("database", "sales"),
            ("output_location", "s3://results/athena/"),
        ]);

        let config = driver.build_config(&original).expect("valid config");

        assert_eq!(driver.extract_values(&config), original);
    }

    #[test]
    fn extract_values_ignores_a_config_of_another_driver() {
        assert!(
            AthenaDriver::new()
                .extract_values(&DbConfig::default_s3())
                .is_empty()
        );
    }
}
