use std::sync::LazyLock;

use aws_config::{AppName, BehaviorVersion, Region};
use aws_sdk_athena::Client;
use aws_sdk_athena::config::{Builder as AthenaConfigBuilder, Credentials};
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{DbConfig, DbError};

pub(crate) const DEFAULT_WORKGROUP: &str = "primary";
pub(crate) const DEFAULT_CATALOG: &str = "AwsDataCatalog";

/// Validated settings of an Athena connection, resolved from
/// `DbConfig::Athena`. Holds no secret.
#[derive(Debug, Clone)]
pub(crate) struct AthenaProfileConfig {
    pub(crate) region: String,
    pub(crate) profile: Option<String>,
    pub(crate) access_key_id: Option<String>,
    pub(crate) workgroup: String,
    pub(crate) catalog: String,
    pub(crate) database: Option<String>,
    pub(crate) output_location: Option<String>,
}

impl AthenaProfileConfig {
    /// Non-sensitive summary attached to formatted errors.
    pub(crate) fn diagnostic_detail(&self) -> String {
        format!(
            "region={}, workgroup={}, catalog={}",
            self.region, self.workgroup, self.catalog
        )
    }
}

fn trimmed(value: &str) -> Option<String> {
    let value = value.trim();
    (!value.is_empty()).then(|| value.to_string())
}

fn trimmed_option(value: &Option<String>) -> Option<String> {
    value.as_deref().and_then(trimmed)
}

/// A profile and static keys are alternative credential sources; accepting
/// both would silently ignore one of them.
pub(crate) fn ensure_single_credential_source(
    profile: Option<&str>,
    access_key_id: Option<&str>,
) -> Result<(), DbError> {
    if profile.is_some() && access_key_id.is_some() {
        return Err(DbError::InvalidProfile(
            "Profile and Access Key ID cannot both be set: choose an AWS profile or static access keys, not both".to_string(),
        ));
    }

    Ok(())
}

pub(crate) fn ensure_output_location(output_location: Option<&str>) -> Result<(), DbError> {
    match output_location {
        Some(location) if !location.starts_with("s3://") => Err(DbError::InvalidProfile(
            "Query Result Location must be an s3:// URI, for example s3://my-bucket/athena-results/".to_string(),
        )),
        _ => Ok(()),
    }
}

pub(crate) fn profile_config(config: &DbConfig) -> Result<AthenaProfileConfig, DbError> {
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
        return Err(DbError::InvalidProfile(
            "Expected Athena configuration".to_string(),
        ));
    };

    let region = trimmed(region)
        .ok_or_else(|| DbError::InvalidProfile("AWS Region is required".to_string()))?;
    let profile = trimmed_option(profile);
    let access_key_id = trimmed_option(access_key_id);
    ensure_single_credential_source(profile.as_deref(), access_key_id.as_deref())?;
    let output_location = trimmed_option(output_location);
    ensure_output_location(output_location.as_deref())?;

    Ok(AthenaProfileConfig {
        region,
        profile,
        access_key_id,
        workgroup: trimmed(workgroup).unwrap_or_else(|| DEFAULT_WORKGROUP.to_string()),
        catalog: trimmed(catalog).unwrap_or_else(|| DEFAULT_CATALOG.to_string()),
        database: trimmed_option(database),
        output_location,
    })
}

/// Builds an Athena client from exactly one credential source: an AWS
/// profile/SSO session or static access keys, which `profile_config`
/// guarantees are never both set. With neither, the default credential chain
/// applies. Static keys without their secret are refused, so the default
/// chain never stands in for the configured identity.
pub(crate) fn build_client(
    config: &AthenaProfileConfig,
    secret_access_key: Option<&SecretString>,
) -> Result<Client, DbError> {
    let static_credentials = match (&config.access_key_id, secret_access_key) {
        (Some(access_key_id), Some(secret_access_key)) => Some(Credentials::new(
            access_key_id,
            secret_access_key.expose_secret(),
            None,
            None,
            "dbflux-athena-static",
        )),
        (Some(_), None) => {
            return Err(DbError::InvalidProfile(
                "Secret Access Key is required when Access Key ID is set".to_string(),
            ));
        }
        (None, _) => None,
    };

    let mut loader =
        aws_config::defaults(BehaviorVersion::latest()).region(Region::new(config.region.clone()));

    match AppName::new(dbflux_core::client_identity_token()) {
        Ok(app_name) => loader = loader.app_name(app_name),
        Err(error) => log::warn!("failed to set AWS SDK app name: {error}"),
    }

    if let Some(profile) = &config.profile {
        loader = loader.profile_name(profile);
    }

    let sdk_config = runtime().block_on(loader.load());
    let mut builder = AthenaConfigBuilder::from(&sdk_config);

    if let Some(credentials) = static_credentials {
        builder = builder.credentials_provider(credentials);
    }

    Ok(Client::from_conf(builder.build()))
}

/// Tokio runtime for the driver's SDK calls: `Connection` methods are
/// synchronous and the AWS SDK is async-only.
#[allow(clippy::expect_used)]
static ATHENA_RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Runtime::new().expect("Athena driver failed to construct tokio runtime")
});

pub(crate) fn runtime() -> &'static tokio::runtime::Runtime {
    &ATHENA_RUNTIME
}

#[cfg(test)]
mod tests {
    use super::{DEFAULT_CATALOG, DEFAULT_WORKGROUP, build_client, profile_config};
    use dbflux_core::{DbConfig, DbError};

    fn config(output_location: Option<&str>) -> DbConfig {
        DbConfig::Athena {
            region: " eu-central-1 ".to_string(),
            profile: None,
            access_key_id: None,
            workgroup: "  ".to_string(),
            catalog: String::new(),
            database: Some(" sales ".to_string()),
            output_location: output_location.map(str::to_string),
        }
    }

    #[test]
    fn trims_values_and_fills_defaults() {
        let resolved = profile_config(&config(Some("s3://bucket/results/"))).expect("valid");

        assert_eq!(resolved.region, "eu-central-1");
        assert_eq!(resolved.workgroup, DEFAULT_WORKGROUP);
        assert_eq!(resolved.catalog, DEFAULT_CATALOG);
        assert_eq!(resolved.database.as_deref(), Some("sales"));
        assert_eq!(
            resolved.output_location.as_deref(),
            Some("s3://bucket/results/")
        );
    }

    #[test]
    fn rejects_an_output_location_that_is_not_an_s3_uri() {
        match profile_config(&config(Some("bucket/results"))) {
            Err(DbError::InvalidProfile(message)) => assert!(message.contains("s3://")),
            other => panic!("expected InvalidProfile, got {other:?}"),
        }
    }

    #[test]
    fn rejects_a_profile_together_with_static_keys() {
        let conflicting = DbConfig::Athena {
            region: "us-east-1".to_string(),
            profile: Some("sso".to_string()),
            access_key_id: Some("AKIAEXAMPLE".to_string()),
            workgroup: "primary".to_string(),
            catalog: "AwsDataCatalog".to_string(),
            database: None,
            output_location: None,
        };

        match profile_config(&conflicting) {
            Err(DbError::InvalidProfile(message)) => {
                assert!(message.contains("Profile"));
                assert!(message.contains("Access Key ID"));
            }
            other => panic!("expected InvalidProfile, got {other:?}"),
        }
    }

    #[test]
    fn static_keys_without_their_secret_are_refused() {
        let config = profile_config(&DbConfig::Athena {
            region: "us-east-1".to_string(),
            profile: None,
            access_key_id: Some("AKIAEXAMPLE".to_string()),
            workgroup: "primary".to_string(),
            catalog: "AwsDataCatalog".to_string(),
            database: None,
            output_location: None,
        })
        .expect("valid config");

        match build_client(&config, None) {
            Err(DbError::InvalidProfile(message)) => {
                assert!(message.contains("Secret Access Key"), "{message}");
            }
            Ok(_) => panic!("expected InvalidProfile, got a client"),
            Err(other) => panic!("expected InvalidProfile, got {other:?}"),
        }
    }

    #[test]
    fn rejects_a_config_of_another_driver() {
        assert!(matches!(
            profile_config(&DbConfig::default_s3()),
            Err(DbError::InvalidProfile(_))
        ));
    }
}
