use dbflux_core::{PlaceholderStyle, SqlDialect, Value};

/// Athena's query engine (Trino) dialect: double-quoted identifiers,
/// single-quoted strings, and `OFFSET` written before `LIMIT`.
pub struct AthenaDialect;

impl SqlDialect for AthenaDialect {
    fn quote_identifier(&self, name: &str) -> String {
        format!("\"{}\"", name.replace('"', "\"\""))
    }

    fn qualified_table(&self, database: Option<&str>, table: &str) -> String {
        match database {
            Some(database) => format!(
                "{}.{}",
                self.quote_identifier(database),
                self.quote_identifier(table)
            ),
            None => self.quote_identifier(table),
        }
    }

    fn value_to_literal(&self, value: &Value) -> String {
        match value {
            Value::Null | Value::Unsupported(_) => "NULL".to_string(),
            Value::Bool(value) => if *value { "true" } else { "false" }.to_string(),
            Value::Int(value) => value.to_string(),
            Value::Float(value) if value.is_finite() => value.to_string(),
            Value::Float(value) if value.is_nan() => "nan()".to_string(),
            Value::Float(value) if value.is_sign_positive() => "infinity()".to_string(),
            Value::Float(_) => "-infinity()".to_string(),
            Value::Decimal(value) => format!("DECIMAL '{}'", self.escape_string(value)),
            Value::Text(value) | Value::Json(value) | Value::ObjectId(value) => {
                format!("'{}'", self.escape_string(value))
            }
            Value::Bytes(value) => format!("X'{}'", hex::encode(value)),
            Value::DateTime(value) => {
                format!("TIMESTAMP '{}'", value.format("%Y-%m-%d %H:%M:%S%.3f"))
            }
            Value::Date(value) => format!("DATE '{}'", value.format("%Y-%m-%d")),
            Value::Time(value) => format!("TIME '{}'", value.format("%H:%M:%S%.3f")),
            Value::Array(values) => format!(
                "ARRAY[{}]",
                values
                    .iter()
                    .map(|value| self.value_to_literal(value))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Value::Document(_) => "NULL".to_string(),
        }
    }

    fn escape_string(&self, value: &str) -> String {
        value.replace('\'', "''")
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn limit_offset_clause(&self, n: u32, offset: u64) -> String {
        if offset == 0 {
            return self.limit_clause(n);
        }
        format!("OFFSET {offset} LIMIT {n}")
    }

    fn select_limit_offset_clause(
        &self,
        limit: Option<u64>,
        offset: u64,
        _has_order_by: bool,
    ) -> Option<String> {
        match (limit, offset) {
            (None, 0) => None,
            (Some(limit), 0) => Some(format!("LIMIT {limit}")),
            (None, offset) => Some(format!("OFFSET {offset}")),
            (Some(limit), offset) => Some(format!("OFFSET {offset}\nLIMIT {limit}")),
        }
    }
}

pub static ATHENA_DIALECT: AthenaDialect = AthenaDialect;

#[cfg(test)]
mod tests {
    use super::ATHENA_DIALECT;
    use dbflux_core::{SqlDialect, Value};

    #[test]
    fn quotes_identifiers_with_double_quotes() {
        assert_eq!(ATHENA_DIALECT.quote_identifier("events"), "\"events\"");
        assert_eq!(
            ATHENA_DIALECT.quote_identifier("odd\"name"),
            "\"odd\"\"name\""
        );
        assert_eq!(
            ATHENA_DIALECT.qualified_table(Some("analytics"), "events"),
            "\"analytics\".\"events\""
        );
    }

    #[test]
    fn escapes_string_literals_by_doubling_quotes() {
        assert_eq!(
            ATHENA_DIALECT.value_to_literal(&Value::Text("it's".to_string())),
            "'it''s'"
        );
    }

    #[test]
    fn writes_offset_before_limit() {
        assert_eq!(ATHENA_DIALECT.limit_offset_clause(50, 0), "LIMIT 50");
        assert_eq!(
            ATHENA_DIALECT.limit_offset_clause(50, 100),
            "OFFSET 100 LIMIT 50"
        );
        assert_eq!(
            ATHENA_DIALECT.select_limit_offset_clause(Some(10), 20, true),
            Some("OFFSET 20\nLIMIT 10".to_string())
        );
        assert_eq!(
            ATHENA_DIALECT.select_limit_offset_clause(None, 0, false),
            None
        );
    }
}
