//! Mapping from Athena type names and result strings to core values.
//!
//! `GetQueryResults` returns every cell as a string next to the column's type
//! name, and the Glue catalog reports column types as Hive type strings
//! (`decimal(10,2)`, `array<string>`). Both go through [`base_type`].

use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use dbflux_core::{ColumnKind, Value};

/// The type name without its parameters, lowercased:
/// `decimal(10,2)` and `DECIMAL` both give `decimal`.
pub fn base_type(type_name: &str) -> String {
    let lowered = type_name.trim().to_ascii_lowercase();
    let end = lowered.find(['(', '<']).unwrap_or(lowered.len());

    lowered.get(..end).unwrap_or(&lowered).trim().to_string()
}

pub fn athena_type_to_column_kind(type_name: &str) -> ColumnKind {
    match base_type(type_name).as_str() {
        "tinyint" | "smallint" | "int" | "integer" | "bigint" => ColumnKind::Integer,
        "float" | "real" | "double" | "decimal" => ColumnKind::Float,
        "date" | "timestamp" | "timestamp with time zone" => ColumnKind::Timestamp,
        "char" | "varchar" | "string" => ColumnKind::Text,
        _ => ColumnKind::Unknown,
    }
}

/// Converts one result cell of a column whose [`base_type`] is `base_type`.
/// A cell that does not parse as its declared type stays text, so no value is
/// dropped.
pub fn athena_value(base_type: &str, raw: Option<&str>) -> Value {
    let Some(raw) = raw else {
        return Value::Null;
    };

    let parsed = match base_type {
        "boolean" => raw.parse::<bool>().ok().map(Value::Bool),
        "tinyint" | "smallint" | "int" | "integer" | "bigint" => {
            raw.parse::<i64>().ok().map(Value::Int)
        }
        "float" | "real" | "double" => parse_float(raw).map(Value::Float),
        "decimal" => Some(Value::Decimal(raw.to_string())),
        "date" => NaiveDate::parse_from_str(raw, "%Y-%m-%d")
            .ok()
            .map(Value::Date),
        "time" => NaiveTime::parse_from_str(raw, "%H:%M:%S%.f")
            .ok()
            .map(Value::Time),
        "timestamp" => parse_timestamp(raw),
        "timestamp with time zone" => raw.strip_suffix(" UTC").and_then(parse_timestamp),
        "json" => Some(Value::Json(raw.to_string())),
        _ => None,
    };

    parsed.unwrap_or_else(|| Value::Text(raw.to_string()))
}

fn parse_float(raw: &str) -> Option<f64> {
    match raw {
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        "NaN" => Some(f64::NAN),
        _ => raw.parse::<f64>().ok(),
    }
}

fn parse_timestamp(raw: &str) -> Option<Value> {
    NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f")
        .ok()
        .map(|timestamp| Value::DateTime(timestamp.and_utc()))
}

#[cfg(test)]
mod tests {
    use super::{athena_type_to_column_kind, athena_value, base_type};
    use chrono::{NaiveDate, TimeZone, Utc};
    use dbflux_core::{ColumnKind, Value};

    #[test]
    fn base_type_drops_parameters() {
        assert_eq!(base_type("decimal(10,2)"), "decimal");
        assert_eq!(base_type("ARRAY<string>"), "array");
        assert_eq!(base_type(" varchar(32) "), "varchar");
        assert_eq!(
            base_type("timestamp with time zone"),
            "timestamp with time zone"
        );
    }

    #[test]
    fn column_kinds_follow_type_families() {
        assert_eq!(athena_type_to_column_kind("bigint"), ColumnKind::Integer);
        assert_eq!(athena_type_to_column_kind("integer"), ColumnKind::Integer);
        assert_eq!(athena_type_to_column_kind("double"), ColumnKind::Float);
        assert_eq!(
            athena_type_to_column_kind("decimal(38,9)"),
            ColumnKind::Float
        );
        assert_eq!(athena_type_to_column_kind("date"), ColumnKind::Timestamp);
        assert_eq!(
            athena_type_to_column_kind("timestamp"),
            ColumnKind::Timestamp
        );
        assert_eq!(athena_type_to_column_kind("varchar"), ColumnKind::Text);
        assert_eq!(athena_type_to_column_kind("string"), ColumnKind::Text);
        assert_eq!(
            athena_type_to_column_kind("map<string,int>"),
            ColumnKind::Unknown
        );
        assert_eq!(athena_type_to_column_kind("boolean"), ColumnKind::Unknown);
    }

    #[test]
    fn converts_scalar_cells() {
        assert_eq!(athena_value("bigint", Some("42")), Value::Int(42));
        assert_eq!(athena_value("double", Some("1.5")), Value::Float(1.5));
        assert_eq!(athena_value("boolean", Some("true")), Value::Bool(true));
        assert_eq!(
            athena_value("decimal", Some("12.340")),
            Value::Decimal("12.340".to_string())
        );
        assert_eq!(
            athena_value("varchar", Some("hello")),
            Value::Text("hello".to_string())
        );
        assert_eq!(athena_value("bigint", None), Value::Null);
    }

    #[test]
    fn converts_temporal_cells() {
        assert_eq!(
            athena_value("date", Some("2026-03-04")),
            Value::Date(NaiveDate::from_ymd_opt(2026, 3, 4).expect("valid date"))
        );
        assert_eq!(
            athena_value("timestamp", Some("2026-03-04 05:06:07.089")),
            Value::DateTime(
                Utc.with_ymd_and_hms(2026, 3, 4, 5, 6, 7)
                    .single()
                    .expect("valid timestamp")
                    + chrono::Duration::milliseconds(89)
            )
        );
        assert_eq!(
            athena_value(
                "timestamp with time zone",
                Some("2026-03-04 05:06:07.000 UTC")
            ),
            Value::DateTime(
                Utc.with_ymd_and_hms(2026, 3, 4, 5, 6, 7)
                    .single()
                    .expect("valid timestamp")
            )
        );
    }

    #[test]
    fn unparseable_cells_stay_text() {
        assert_eq!(
            athena_value(
                "timestamp with time zone",
                Some("2026-03-04 05:06:07.000 Europe/Berlin")
            ),
            Value::Text("2026-03-04 05:06:07.000 Europe/Berlin".to_string())
        );
        assert_eq!(
            athena_value("array", Some("[1, 2]")),
            Value::Text("[1, 2]".to_string())
        );
        assert_eq!(
            athena_value("bigint", Some("not-a-number")),
            Value::Text("not-a-number".to_string())
        );
    }

    #[test]
    fn float_cells_accept_special_values() {
        assert_eq!(
            athena_value("double", Some("Infinity")),
            Value::Float(f64::INFINITY)
        );
        match athena_value("real", Some("NaN")) {
            Value::Float(value) => assert!(value.is_nan()),
            other => panic!("expected a float, got {other:?}"),
        }
    }
}
