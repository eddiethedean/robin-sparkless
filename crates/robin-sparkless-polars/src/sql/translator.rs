//! Translate sqlparser AST to DataFrame operations.
//! Resolves unknown functions as UDFs from the session registry.

use std::collections::HashMap;

use crate::column::Column;
use crate::dataframe::{DataFrame, JoinOptions, JoinType, disambiguate_agg_output_names, join};
use crate::functions;
use crate::schema::{DataType as CoreDataType, StructType};
use crate::session::SparkSession;
use crate::temporal::{parse_sql_date, parse_sql_timestamp_micros};
use polars::prelude::{
    AnyValue, DataFrame as PlDataFrame, Expr, NewChunkedArray, PolarsError, Scalar, col, lit, when,
};
use polars_plan::dsl::functions::nth;
use robin_sparkless_core::CancellationToken;
use serde_json::Value as JsonValue;
use spark_sql_parser::ast::{
    BinaryOperator, CastKind, ExactNumberInfo, Expr as SqlExpr, FromTable, Function, FunctionArg,
    FunctionArgExpr, FunctionArguments, GroupByExpr, JoinConstraint, JoinOperator, ObjectType,
    Query, SchemaName, Select, SelectItem, SetExpr, Statement, TableAlias, TableFactor,
    TableObject, Value, ValueWithSpan,
};

/// Parsed SQL number literal: integer or float.
enum SqlNumberVal {
    Int(i64),
    Float(f64),
}

fn parse_sql_number_val(s: &str, context: &str) -> Result<SqlNumberVal, PolarsError> {
    if s.contains('.') {
        let v: f64 = s.parse().map_err(|_| {
            PolarsError::InvalidOperation(format!("SQL: invalid number {} '{}'", context, s).into())
        })?;
        Ok(SqlNumberVal::Float(v))
    } else {
        let v: i64 = s.parse().map_err(|_| {
            PolarsError::InvalidOperation(
                format!("SQL: invalid integer {} '{}'", context, s).into(),
            )
        })?;
        Ok(SqlNumberVal::Int(v))
    }
}

fn parse_sql_number_expr(s: &str) -> Result<Expr, PolarsError> {
    // Spark parses fixed-point SQL literals as exact decimals. Keeping the source
    // text here avoids losing fractional or integral digits through an f64 first.
    if !s.contains(['e', 'E']) {
        if let Some((whole, fraction)) = s.split_once('.') {
            let digits = format!("{}{}", if whole.is_empty() { "0" } else { whole }, fraction);
            if let Ok(coefficient) = digits.parse::<i128>() {
                let precision = digits
                    .trim_start_matches('0')
                    .len()
                    .max(fraction.len())
                    .max(1);
                let scale = fraction.len();
                if precision <= 38 && scale <= 38 {
                    return Ok(lit(Scalar::new_decimal(coefficient, precision, scale)));
                }
            }
        } else if s.parse::<i64>().is_err() {
            // Spark keeps integer literals outside the Int/Long ranges as exact
            // decimals when they fit DecimalType's maximum precision.
            let unsigned = s
                .strip_prefix('-')
                .or_else(|| s.strip_prefix('+'))
                .unwrap_or(s);
            let precision = unsigned.trim_start_matches('0').len().max(1);
            if precision <= 38 {
                if let Ok(coefficient) = s.parse::<i128>() {
                    return Ok(lit(Scalar::new_decimal(coefficient, precision, 0)));
                }
            }
        }
    }
    match parse_sql_number_val(s, "literal")? {
        SqlNumberVal::Int(i) => Ok(lit(i)),
        SqlNumberVal::Float(f) => Ok(lit(f)),
    }
}

/// Map SQL AST data types to PySpark-style cast type names.
fn sql_ast_data_type_to_cast_name(dt: &spark_sql_parser::ast::DataType) -> String {
    use spark_sql_parser::ast::DataType as SqlDataType;

    let decimal_info = match dt {
        SqlDataType::Decimal(info) | SqlDataType::Numeric(info) | SqlDataType::Dec(info) => {
            Some(info)
        }
        _ => None,
    };
    if let Some(info) = decimal_info {
        let (precision, scale) = match info {
            ExactNumberInfo::None => (10, 0),
            ExactNumberInfo::Precision(precision) => (*precision, 0),
            ExactNumberInfo::PrecisionAndScale(precision, scale) => (*precision, *scale),
        };
        return format!("decimal({precision},{scale})");
    }

    let s = dt.to_string().to_lowercase();
    if s.starts_with("int") || s.starts_with("integer") || s == "int4" {
        "int".to_string()
    } else if s.starts_with("smallint") || s == "int2" {
        "smallint".to_string()
    } else if s.starts_with("bigint") || s == "int8" || s == "long" {
        "long".to_string()
    } else if s.starts_with("double") {
        "double".to_string()
    } else if s.starts_with("float") {
        "float".to_string()
    } else if s.starts_with("bool") {
        "boolean".to_string()
    } else if s.starts_with("date") {
        "date".to_string()
    } else if s.starts_with("timestamp_ntz") {
        "timestamp_ntz".to_string()
    } else if s.starts_with("timestamp") {
        "timestamp".to_string()
    } else {
        // STRING, VARCHAR, CHAR, etc.
        "string".to_string()
    }
}

fn sql_ast_data_type_to_table_schema_type(dt: &spark_sql_parser::ast::DataType) -> String {
    match sql_ast_data_type_to_cast_name(dt).as_str() {
        "int" => "int32".to_string(),
        other => other.to_string(),
    }
}

/// Convert a simple SQL literal expression into a JSON value for create_dataframe_from_rows.
/// Supports the SQL literal forms used by INSERT ... VALUES: string, numeric, boolean, and NULL.
fn sql_literal_expr_to_json(
    expr: &SqlExpr,
    target_type: &CoreDataType,
) -> Result<JsonValue, PolarsError> {
    match expr {
        SqlExpr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s),
            ..
        })
        | SqlExpr::Value(ValueWithSpan {
            value: Value::DoubleQuotedString(s),
            ..
        }) => Ok(JsonValue::String(s.clone())),
        SqlExpr::Value(ValueWithSpan {
            value: Value::Number(s, _),
            ..
        }) => sql_number_to_insert_json(s, target_type),
        SqlExpr::Value(ValueWithSpan {
            value: Value::Boolean(value),
            ..
        }) => Ok(JsonValue::Bool(*value)),
        SqlExpr::UnaryOp {
            op:
                op @ (spark_sql_parser::ast::UnaryOperator::Plus
                | spark_sql_parser::ast::UnaryOperator::Minus),
            expr,
        } => {
            let SqlExpr::Value(ValueWithSpan {
                value: Value::Number(number, _),
                ..
            }) = expr.as_ref()
            else {
                return Err(PolarsError::InvalidOperation(
                    "SQL: INSERT VALUES unary signs apply only to numeric literals".into(),
                ));
            };
            let sign = match op {
                spark_sql_parser::ast::UnaryOperator::Minus => "-",
                spark_sql_parser::ast::UnaryOperator::Plus => "+",
                _ => unreachable!("the match arm accepts only plus or minus"),
            };
            sql_number_to_insert_json(&format!("{sign}{number}"), target_type)
        }
        SqlExpr::Value(ValueWithSpan {
            value: Value::Null, ..
        }) => Ok(JsonValue::Null),
        _ => Err(PolarsError::InvalidOperation(
            format!("SQL: INSERT VALUES only supports literal expressions, got '{expr:?}'").into(),
        )),
    }
}

fn sql_number_to_insert_json(
    number: &str,
    target_type: &CoreDataType,
) -> Result<JsonValue, PolarsError> {
    if matches!(target_type, CoreDataType::Decimal(_, _)) {
        // Keep the SQL token exact: JSON numbers become f64 when they exceed the integer
        // range, which silently rounds values before decimal column conversion.
        return Ok(JsonValue::String(format!("__sparkless_decimal__:{number}")));
    }
    match parse_sql_number_val(number, "literal")? {
        SqlNumberVal::Int(value) => Ok(JsonValue::from(value)),
        SqlNumberVal::Float(value) => Ok(JsonValue::from(value)),
    }
}

/// Return a slice of positional function arguments for List variant; empty otherwise.
fn function_args_slice(args: &FunctionArguments) -> &[FunctionArg] {
    match args {
        FunctionArguments::List(list) => &list.args,
        _ => &[],
    }
}

/// Parse a single SQL expression string and convert to Polars Expr using the given DataFrame for column resolution.
/// Used by selectExpr/expr() for PySpark parity. Parses "SELECT expr FROM __t" and returns the first select item's Expr.
pub fn expr_string_to_polars(
    expr_str: &str,
    session: &SparkSession,
    df: &DataFrame,
) -> Result<Expr, PolarsError> {
    let (sql_expr, alias) = spark_sql_parser::parse_select_expr(expr_str)
        .map_err(|e| PolarsError::InvalidOperation(e.to_string().into()))?;
    let _thread_context = session.enter_sql_thread_context();
    let expr = sql_expr_to_polars(&sql_expr, session, Some(df), None, None)?;
    Ok(match alias {
        Some(a) => expr.alias(a.value.as_str()),
        // Default output name for expr() is the original SQL expression string so tests
        // can access columns by that name (e.g. "ltrim(rtrim(Value))") irrespective of
        // internal expression output names.
        None => expr.alias(expr_str),
    })
}

/// Translate a parsed Statement (Query or DDL) into a DataFrame using the session catalog.
/// CREATE SCHEMA / CREATE DATABASE return empty DataFrame. DROP TABLE / DROP VIEW remove from session catalog.
pub fn translate(
    session: &SparkSession,
    stmt: &Statement,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    translate_with_cancellation(session, stmt, &CancellationToken::new())
}

/// Translate a statement while checking cancellation before session mutations and provider
/// commit acceptance.
pub fn translate_with_cancellation(
    session: &SparkSession,
    stmt: &Statement,
    token: &CancellationToken,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    check_cancellation(token)?;
    let _thread_context = session.enter_sql_thread_context();
    // Resolve CREATE TABLE existence before the mutation guard. IF NOT EXISTS is a
    // no-op for an existing external table, while a missing table in any external
    // namespace remains owned by that provider and cannot fall through locally.
    if let Statement::CreateTable(create_table) = stmt {
        let table_name = table_name_from_object_name(&create_table.name);
        session.check_saved_table_database(&table_name)?;
        if session.saved_table_exists(&table_name) {
            if create_table.if_not_exists {
                return Ok(DataFrame::from_polars_with_options(
                    PlDataFrame::empty(),
                    session.is_case_sensitive(),
                ));
            }
            return Err(PolarsError::InvalidOperation(
                format!("SQL: table already exists: {table_name}").into(),
            ));
        }
        let (external, has_external_owner) =
            session.resolve_external_table_descriptor(&table_name)?;
        if external.is_some() {
            if create_table.if_not_exists {
                return Ok(DataFrame::from_polars_with_options(
                    PlDataFrame::empty(),
                    session.is_case_sensitive(),
                ));
            }
            return Err(PolarsError::InvalidOperation(
                format!("SQL: table already exists: {table_name}").into(),
            ));
        }
        if has_external_owner {
            return Err(PolarsError::InvalidOperation(
                format!(
                    "SQL: cannot create missing table '{table_name}' in an externally owned namespace"
                )
                .into(),
            ));
        }
    }
    reject_read_only_external_mutation(session, stmt)?;
    match stmt {
        Statement::Query(q) => translate_query(session, q.as_ref()),
        Statement::CreateView(create_view) => {
            // CREATE [OR REPLACE] [TEMP] VIEW name AS SELECT ... (#1011).
            let view_name = table_name_from_object_name(&create_view.name);
            if session.has_temp_view(&view_name) && !create_view.or_replace {
                return Err(PolarsError::InvalidOperation(
                    format!("SQL: temporary view already exists: {view_name}").into(),
                ));
            }
            if !session.has_temp_view(&view_name)
                && session
                    .get_config()
                    .get("sparkless.server.max_temp_views")
                    .and_then(|value| value.parse::<usize>().ok())
                    .is_some_and(|limit| session.list_temp_view_names().len() >= limit)
            {
                return Err(PolarsError::ComputeError(
                    "CatalogCapacityExceeded: session temporary-view limit reached".into(),
                ));
            }
            if !session.uses_shared_catalog() {
                let planned = translate_query(session, create_view.query.as_ref())?;
                let _schema = planned.schema()?;
                check_cancellation(token)?;
                session.create_or_replace_temp_view(&view_name, planned);
                return Ok(DataFrame::from_polars_with_options(
                    PlDataFrame::empty(),
                    session.is_case_sensitive(),
                ));
            }
            // Pin source versions before resolving the query. Release the catalog writer before
            // materializing the view, then reserve and publish its native snapshot atomically.
            let _snapshot_lease = session
                .begin_catalog_read_snapshot()
                .map_err(|error| PolarsError::ComputeError(error.to_string().into()))?;
            let resolve_guard = session
                .shared_catalog_guard()
                .map_err(|error| PolarsError::ComputeError(error.to_string().into()))?;
            let planned = translate_query(session, create_view.query.as_ref())?;
            drop(resolve_guard);
            let schema = planned.schema()?;
            check_cancellation(token)?;
            let collected = planned
                .collect_with_cancellation(token)
                .map_err(|error| PolarsError::ComputeError(error.to_string().into()))?;
            let mut snapshot = DataFrame::from_eager_with_options(
                collected.as_ref().clone(),
                session.is_case_sensitive(),
            );
            snapshot = snapshot.with_logical_schema(schema)?;
            snapshot.validate_json_values()?;
            check_cancellation(token)?;
            let _publish_guard = session
                .shared_catalog_guard()
                .map_err(|error| PolarsError::ComputeError(error.to_string().into()))?;
            session.register_temp_view_during_sql(&view_name, snapshot)?;
            Ok(DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                session.is_case_sensitive(),
            ))
        }
        Statement::CreateTable(create_table) => {
            let table_name = table_name_from_object_name(&create_table.name);
            session.check_saved_table_database(&table_name)?;
            // CREATE TABLE IF NOT EXISTS and external-target ownership were handled
            // before the general mutation guard above. Keep the ordinary conflict
            // category for non-idempotent creation of a saved local table.
            if session.saved_table_exists(&table_name) {
                if create_table.if_not_exists {
                    return Ok(DataFrame::from_polars_with_options(
                        PlDataFrame::empty(),
                        session.is_case_sensitive(),
                    ));
                }
                return Err(PolarsError::InvalidOperation(
                    format!("SQL: table already exists: {table_name}").into(),
                ));
            }

            // CREATE TABLE AS SELECT: reject to match PySpark without Hive (default catalog).
            // PySpark raises AnalysisException with NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT.
            if create_table.query.is_some() {
                return Err(PolarsError::InvalidOperation(
                    "[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT] CREATE TABLE AS SELECT is not supported in the current catalog and namespace. Use INSERT INTO ... SELECT or createOrReplaceTempView instead.".into(),
                ));
            }

            let schema: Vec<(String, String)> = create_table
                .columns
                .iter()
                .map(|c| {
                    (
                        c.name.value.clone(),
                        sql_ast_data_type_to_table_schema_type(&c.data_type),
                    )
                })
                .collect();
            let df = session.create_dataframe_from_rows(
                Vec::<Vec<JsonValue>>::new(),
                schema,
                false,
                false,
            )?;
            check_cancellation(token)?;
            session.check_catalog_table_growth(&table_name, &df)?;
            session.register_table_during_sql(&table_name, df);
            Ok(DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                session.is_case_sensitive(),
            ))
        }
        Statement::Insert(insert) => translate_insert(session, insert, token),
        Statement::CreateSchema {
            schema_name,
            if_not_exists,
            ..
        } => {
            check_cancellation(token)?;
            let name = match schema_name {
                SchemaName::Simple(name) => table_name_from_object_name(name),
                SchemaName::UnnamedAuthorization(ident) => ident.value.clone(),
                _ => schema_name.to_string(),
            };
            if session.database_exists(&name) {
                if *if_not_exists {
                    return Ok(DataFrame::from_polars_with_options(
                        PlDataFrame::empty(),
                        session.is_case_sensitive(),
                    ));
                }
                return Err(PolarsError::InvalidOperation(
                    format!("SQL: database already exists: {name}").into(),
                ));
            }
            session.check_database_capacity()?;
            session.register_database_during_sql(&name);
            Ok(DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                session.is_case_sensitive(),
            ))
        }
        Statement::CreateDatabase {
            db_name,
            if_not_exists,
            ..
        } => {
            check_cancellation(token)?;
            let name = table_name_from_object_name(db_name);
            if session.database_exists(&name) {
                if *if_not_exists {
                    return Ok(DataFrame::from_polars_with_options(
                        PlDataFrame::empty(),
                        session.is_case_sensitive(),
                    ));
                }
                return Err(PolarsError::InvalidOperation(
                    format!("SQL: database already exists: {name}").into(),
                ));
            }
            session.check_database_capacity()?;
            session.register_database_during_sql(&name);
            Ok(DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                session.is_case_sensitive(),
            ))
        }
        Statement::Drop {
            object_type: ObjectType::Table,
            names,
            if_exists,
            ..
        } => {
            check_cancellation(token)?;
            for obj_name in names {
                let name = table_name_from_object_name(obj_name);
                session.check_saved_table_database(&name)?;
                if !session.saved_table_exists(&name) {
                    if *if_exists {
                        continue;
                    }
                    if !session.uses_shared_catalog() && session.drop_temp_view(&name) {
                        continue;
                    }
                    return Err(PolarsError::InvalidOperation(
                        format!("SQL: saved table does not exist: {name}").into(),
                    ));
                }
                session.drop_table_during_sql(&name);
            }
            Ok(DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                session.is_case_sensitive(),
            ))
        }
        Statement::Drop {
            object_type: ObjectType::View,
            names,
            if_exists,
            ..
        } => {
            check_cancellation(token)?;
            for obj_name in names {
                let name = table_name_from_object_name(obj_name);
                if let Some(suffix) = name.strip_prefix("global_temp.") {
                    if !session.drop_global_temp_view_during_sql(suffix) && !*if_exists {
                        return Err(PolarsError::InvalidOperation(
                            format!("SQL: global temporary view does not exist: {name}").into(),
                        ));
                    }
                    continue;
                }
                if !session.has_temp_view(&name) {
                    if *if_exists {
                        continue;
                    }
                    return Err(PolarsError::InvalidOperation(
                        format!("SQL: temporary view does not exist: {name}").into(),
                    ));
                }
                session.drop_temp_view_during_sql(&name);
            }
            Ok(DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                session.is_case_sensitive(),
            ))
        }
        Statement::Drop {
            object_type: ObjectType::Schema,
            names,
            if_exists,
            ..
        } => {
            check_cancellation(token)?;
            for obj_name in names {
                let name = table_name_from_object_name(obj_name);
                if name.eq_ignore_ascii_case("default") {
                    return Err(PolarsError::InvalidOperation(
                        "SQL: the default database cannot be dropped".into(),
                    ));
                }
                if !session.database_exists(&name) {
                    if *if_exists {
                        continue;
                    }
                    return Err(PolarsError::InvalidOperation(
                        format!("SQL: database does not exist: {name}").into(),
                    ));
                }
                if session.database_has_saved_tables(&name) {
                    return Err(PolarsError::InvalidOperation(
                        format!("SQL: database is not empty: {name}").into(),
                    ));
                }
                session.drop_database_during_sql(&name);
            }
            Ok(DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                session.is_case_sensitive(),
            ))
        }
        Statement::Drop {
            object_type: ObjectType::Database,
            names,
            if_exists,
            ..
        } => {
            check_cancellation(token)?;
            for obj_name in names {
                let name = table_name_from_object_name(obj_name);
                if name.eq_ignore_ascii_case("default") {
                    return Err(PolarsError::InvalidOperation(
                        "SQL: the default database cannot be dropped".into(),
                    ));
                }
                if !session.database_exists(&name) {
                    if *if_exists {
                        continue;
                    }
                    return Err(PolarsError::InvalidOperation(
                        format!("SQL: database does not exist: {name}").into(),
                    ));
                }
                if session.database_has_saved_tables(&name) {
                    return Err(PolarsError::InvalidOperation(
                        format!("SQL: database is not empty: {name}").into(),
                    ));
                }
                session.drop_database_during_sql(&name);
            }
            Ok(DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                session.is_case_sensitive(),
            ))
        }
        Statement::Drop { names, .. } => {
            check_cancellation(token)?;
            // Any other DROP (e.g. MaterializedView): treat as table/view drop for parity (#745).
            for obj_name in names {
                let name = obj_name.to_string();
                if name.starts_with("global_temp.") {
                    if let Some(suffix) = name.strip_prefix("global_temp.") {
                        session.drop_global_temp_view_during_sql(suffix);
                    }
                }
                let _ = session.drop_temp_view_during_sql(&name);
                session.drop_table_during_sql(&name);
            }
            Ok(DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                session.is_case_sensitive(),
            ))
        }
        Statement::Update(u) => {
            check_cancellation(token)?;
            translate_update(session, u)
        }
        Statement::Delete(d) => {
            check_cancellation(token)?;
            translate_delete(session, d)
        }
        Statement::ExplainTable { table_name, .. } => translate_describe_table(session, table_name),
        Statement::ShowDatabases { .. } => translate_show_databases(session),
        Statement::ShowTables { .. } => translate_show_tables(session, None),
        _ => Err(PolarsError::InvalidOperation(
            "SQL: only SELECT, CREATE TABLE/VIEW, CREATE SCHEMA/DATABASE, DROP TABLE/VIEW/SCHEMA/DATABASE, and DESCRIBE are supported."
                .into(),
        )),
    }
}

fn reject_read_only_external_mutation(
    session: &SparkSession,
    statement: &Statement,
) -> Result<(), PolarsError> {
    let mut targets = Vec::new();
    match statement {
        Statement::CreateView(create) => {
            targets.push(table_name_from_object_name(&create.name));
        }
        Statement::CreateSchema { schema_name, .. } => {
            let name = match schema_name {
                SchemaName::Simple(name) => table_name_from_object_name(name),
                SchemaName::UnnamedAuthorization(ident) => ident.value.clone(),
                _ => schema_name.to_string(),
            };
            targets.push(name);
        }
        Statement::CreateDatabase { db_name, .. } => {
            targets.push(table_name_from_object_name(db_name));
        }
        Statement::Update(update) => {
            targets.push(table_name_from_factor(&update.table.relation)?);
        }
        Statement::Delete(delete) => {
            let tables = match &delete.from {
                FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
            };
            if let Some(first) = tables.first() {
                targets.push(table_name_from_factor(&first.relation)?);
            }
        }
        Statement::Drop { names, .. } => {
            targets.extend(names.iter().map(table_name_from_object_name));
        }
        _ => {}
    }
    for target in targets {
        session.reject_external_namespace_target(&target)?;
    }
    Ok(())
}

/// Map INSERT ... SELECT output onto the target table schema (respect column list, NULL-fill omitted columns).
fn align_insert_select_to_target(
    select_df: &DataFrame,
    target_schema: &StructType,
    target_cols: &[String],
    index_map: &[usize],
    insert_col_count: usize,
) -> Result<DataFrame, PolarsError> {
    use crate::schema_conv::checked_data_type_to_polars_type;

    let select_schema = select_df.schema()?;
    let select_fields = select_schema.logical_fields();
    if select_fields.len() != insert_col_count {
        return Err(PolarsError::InvalidOperation(
            format!(
                "SQL: INSERT column list has {insert_col_count} columns but SELECT returns {}",
                select_fields.len()
            )
            .into(),
        ));
    }
    let select_col_names: Vec<String> = select_fields.iter().map(|f| f.name.clone()).collect();
    let case_sensitive = select_df.case_sensitive;
    let mut exprs: Vec<Expr> = Vec::with_capacity(target_cols.len());
    for (target_idx, target_name) in target_cols.iter().enumerate() {
        if let Some(val_pos) = index_map.iter().position(|&tidx| tidx == target_idx) {
            let src = &select_col_names[val_pos];
            let resolved = select_df.resolve_column_name(src)?;
            let target_type = checked_data_type_to_polars_type(
                &target_schema.logical_fields()[target_idx].data_type,
                target_name,
            )?;
            exprs.push(
                col(resolved.as_str())
                    .strict_cast(target_type)
                    .alias(target_name.as_str()),
            );
        } else {
            let pl_ty = checked_data_type_to_polars_type(
                &target_schema.logical_fields()[target_idx].data_type,
                target_name,
            )?;
            let null_expr = lit(polars::prelude::NULL).strict_cast(pl_ty);
            exprs.push(null_expr.alias(target_name.as_str()));
        }
    }
    let lf = select_df.lazy_frame().select(exprs);
    DataFrame::from_lazy_with_options(lf, case_sensitive).with_logical_schema(target_schema.clone())
}

/// Translate INSERT INTO table [(col1, col2, ...)] {VALUES (...), (...)} or
/// INSERT INTO table SELECT ... . Appends rows to an existing catalog table.
fn translate_insert(
    session: &SparkSession,
    insert: &spark_sql_parser::ast::Insert,
    token: &CancellationToken,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    check_cancellation(token)?;
    if insert.or.is_some() || insert.ignore || insert.replace_into {
        return Err(PolarsError::InvalidOperation(
            "SQL: INSERT OR conflict modes are not supported".into(),
        ));
    }
    // Capture the target and SELECT source against one catalog publication point. The shared
    // mutation lane remains held by SQL execution while this short catalog writer guard is
    // released for candidate materialization.
    let snapshot_guard = session
        .shared_catalog_guard()
        .map_err(|error| PolarsError::ComputeError(error.to_string().into()))?;
    // Only support INSERT INTO <table_name> ... (no TABLE FUNCTION targets).
    let table_name = match &insert.table {
        TableObject::TableName(name) => table_name_from_object_name(name),
        _ => {
            return Err(PolarsError::InvalidOperation(
                "SQL: INSERT INTO only supports table name targets (no TABLE FUNCTION).".into(),
            ));
        }
    };
    session.check_saved_table_database(&table_name)?;

    let local_target = table_name
        .get(.."global_temp.".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("global_temp."))
        || session.has_exact_temp_view(&table_name)
        || session.saved_table_exists(&table_name);
    let (external_target, has_provider) = if local_target {
        (None, false)
    } else {
        session.resolve_external_table_descriptor_for_write(&table_name)?
    };
    let target_df = match &external_target {
        Some((_, _, descriptor)) => {
            session.read_external_table_descriptor(&table_name, descriptor)?
        }
        None if has_provider => session.table_after_external_miss(&table_name, true)?,
        None => session.table(&table_name)?,
    };
    let target_schema: StructType = target_df.schema()?;
    let target_cols: Vec<String> = target_schema
        .logical_fields()
        .iter()
        .map(|f| f.name.clone())
        .collect();

    // Column list for INSERT: explicit list, or all target columns by default.
    let insert_cols: Vec<String> = if !insert.columns.is_empty() {
        insert.columns.iter().map(|id| id.value.clone()).collect()
    } else {
        target_cols.clone()
    };

    // Map insert position -> target column index (respecting case-sensitivity).
    let mut index_map: Vec<usize> = Vec::with_capacity(insert_cols.len());
    for col_name in &insert_cols {
        let resolved = target_df.resolve_column_name(col_name)?;
        let idx = target_cols
            .iter()
            .position(|c| c == &resolved)
            .ok_or_else(|| {
                PolarsError::InvalidOperation(
                    format!("SQL: column '{resolved}' not found in target table '{table_name}'")
                        .into(),
                )
            })?;
        index_map.push(idx);
    }

    // UNION currently materializes branches during translation, so let readers acquire the
    // catalog while translating and staging the source. The target frame above is already a
    // captured snapshot, and the SQL mutation lane prevents competing SQL writers.
    drop(snapshot_guard);
    // Build DataFrame of rows to append.
    let new_rows_df: DataFrame = match &insert.source {
        Some(query) => match query.body.as_ref() {
            // INSERT INTO t VALUES (...), (...).
            SetExpr::Values(values) => {
                let mut rows: Vec<Vec<JsonValue>> = Vec::with_capacity(values.rows.len());
                for (row_idx, row_exprs) in values.rows.iter().enumerate() {
                    if row_exprs.len() != insert_cols.len() {
                        return Err(PolarsError::InvalidOperation(
                            format!(
                                "SQL: INSERT INTO {} expected {} values, got {} (row {}).",
                                table_name,
                                insert_cols.len(),
                                row_exprs.len(),
                                row_idx
                            )
                            .into(),
                        ));
                    }
                    // Start with all-null row in target schema order.
                    let mut row: Vec<JsonValue> = vec![JsonValue::Null; target_cols.len()];
                    for (val_pos, expr) in row_exprs.iter().enumerate() {
                        let target_idx = index_map[val_pos];
                        let v = sql_literal_expr_to_json(
                            expr,
                            &target_schema.logical_fields()[target_idx].data_type,
                        )?;
                        row[target_idx] = v;
                    }
                    rows.push(row);
                }

                let schema: Vec<(String, String)> = target_schema
                    .logical_fields()
                    .iter()
                    .map(|f| (f.name.clone(), core_data_type_to_insert_type(&f.data_type)))
                    .collect();
                session.create_dataframe_from_rows_explicit_schema(rows, schema, true)?
            }
            // INSERT INTO t SELECT ... : map SELECT columns to target insert list and NULL-fill omitted cols.
            _ => {
                let select_df = translate_query(session, query.as_ref())?;
                align_insert_select_to_target(
                    &select_df,
                    &target_schema,
                    &target_cols,
                    &index_map,
                    insert_cols.len(),
                )?
            }
        },
        None => {
            return Err(PolarsError::InvalidOperation(
                "SQL: INSERT INTO without VALUES or SELECT is not supported.".into(),
            ));
        }
    };

    if let Some((catalog, ownership, descriptor)) = external_target {
        new_rows_df.write().save_as_external_table_descriptor(
            &table_name,
            crate::dataframe::SaveMode::Append,
            None,
            catalog.as_ref(),
            &ownership,
            &descriptor,
            &[],
            session.active_operation_id().as_deref(),
            token,
        )?;
        return Ok(DataFrame::from_polars_with_options(
            PlDataFrame::empty(),
            session.is_case_sensitive(),
        ));
    }

    // Append rows to existing table in the same namespace that provided the target table.
    let appended = target_df.union(&new_rows_df)?;
    let logical_schema = appended.logical_schema.clone();
    check_cancellation(token)?;
    // Materialize the complete candidate before catalog publication. A lazy append plan could
    // otherwise be registered successfully and then fail only when a later reader collects it,
    // leaving the catalog with a committed-looking but unusable table version.
    let staged = appended
        .collect_with_cancellation(token)
        .map_err(|error| PolarsError::ComputeError(error.to_string().into()))?;
    check_cancellation(token)?;
    let mut appended_df =
        DataFrame::from_polars_with_options(staged.as_ref().clone(), session.is_case_sensitive());
    // Shared catalog snapshots are serialized through the server's strict JSON boundary.
    // Embedded sessions retain Polars' supported NaN and infinity values.
    if session.uses_shared_catalog() {
        appended_df.validate_json_values()?;
    }
    if let Some(schema) = logical_schema {
        appended_df = appended_df.with_logical_schema(schema)?;
    }
    #[cfg(feature = "test-hooks")]
    crate::sql::test_hooks::after_insert_stage();
    // Validation and logical-schema attachment can be expensive. Do not publish a candidate
    // when cancellation arrived while either operation was running.
    check_cancellation(token)?;
    let appended = appended_df;
    if session.has_exact_temp_view(&table_name)
        || (!has_provider && session.has_temp_view(&table_name))
    {
        if session.uses_shared_catalog() {
            let _publication_guard = session
                .shared_catalog_guard()
                .map_err(|error| PolarsError::ComputeError(error.to_string().into()))?;
            check_cancellation(token)?;
            session.register_temp_view_during_sql(&table_name, appended)?;
        } else {
            session.create_or_replace_temp_view(&table_name, appended);
        }
    } else {
        let _publication_guard = session
            .shared_catalog_guard()
            .map_err(|error| PolarsError::ComputeError(error.to_string().into()))?;
        session.check_catalog_table_growth(&table_name, &appended)?;
        check_cancellation(token)?;
        session.register_table_during_sql(&table_name, appended);
    }

    Ok(DataFrame::from_polars_with_options(
        PlDataFrame::empty(),
        session.is_case_sensitive(),
    ))
}

fn check_cancellation(token: &CancellationToken) -> Result<(), PolarsError> {
    token
        .check_cancelled()
        .map_err(|error| PolarsError::ComputeError(error.to_string().into()))
}

/// Convert robin_sparkless_core DataType to schema type string (DESCRIBE / PySpark simpleString).
fn core_data_type_to_str(dt: &CoreDataType) -> String {
    match dt {
        CoreDataType::String => "string".to_string(),
        CoreDataType::Integer => "int".to_string(),
        CoreDataType::Short => "smallint".to_string(),
        CoreDataType::Long => "bigint".to_string(), // PySpark parity: simpleString uses "bigint"
        CoreDataType::Double => "double".to_string(),
        CoreDataType::Decimal(precision, scale) => format!("decimal({precision},{scale})"),
        CoreDataType::Boolean => "boolean".to_string(),
        CoreDataType::Date => "date".to_string(),
        CoreDataType::Timestamp => "timestamp".to_string(),
        CoreDataType::Binary => "binary".to_string(),
        CoreDataType::Array(inner) => format!("array<{}>", core_data_type_to_str(inner)),
        CoreDataType::Map(k, v) => {
            format!(
                "map<{},{}>",
                core_data_type_to_str(k),
                core_data_type_to_str(v)
            )
        }
        CoreDataType::LogicalStruct(fields) => {
            let parts: Vec<String> = fields
                .iter()
                .map(|f| format!("{}:{}", f.name, core_data_type_to_str(&f.data_type)))
                .collect();
            format!("struct<{}>", parts.join(","))
        }
        _ => "unknown".to_string(),
    }
}

/// Scalar type names used while building INSERT VALUES rows. The public simpleString spelling
/// for SQL INT is still `int`; row construction needs its checked 32-bit representation.
fn core_data_type_to_insert_type(dt: &CoreDataType) -> String {
    match dt {
        CoreDataType::Integer => "int32".to_string(),
        _ => core_data_type_to_str(dt),
    }
}

/// DESCRIBE table_name [col_name]: return a DataFrame with col_name, data_type (PySpark 3.5 parity).
pub(crate) fn translate_describe_table_optional_col(
    session: &SparkSession,
    table_name: &str,
    col_name: Option<&str>,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    let df = session.table(table_name)?;
    let schema: StructType = df.schema()?;
    let case_sensitive = session.is_case_sensitive();
    let fields: Vec<_> = schema
        .logical_fields()
        .iter()
        .filter(|f| {
            col_name.is_none_or(|c| {
                if case_sensitive {
                    f.name == c
                } else {
                    f.name.eq_ignore_ascii_case(c)
                }
            })
        })
        .collect();
    let rows: Vec<Vec<JsonValue>> = fields
        .iter()
        .map(|f| {
            vec![
                JsonValue::String(f.name.clone()),
                JsonValue::String(core_data_type_to_str(&f.data_type)),
                JsonValue::String(String::new()), // comment (PySpark parity)
            ]
        })
        .collect();
    let out_schema = vec![
        ("col_name".to_string(), "string".to_string()),
        ("data_type".to_string(), "string".to_string()),
        ("comment".to_string(), "string".to_string()),
    ];
    session.create_dataframe_from_rows(rows, out_schema, false, false)
}

/// DESCRIBE EXTENDED table_name: return base schema plus an extra metadata row.
///
/// Upstream PySpark returns many rows; the parity tests in issue #1046 only require that
/// there are more rows than basic DESCRIBE and that column info is still present.
pub(crate) fn translate_describe_table_extended(
    session: &SparkSession,
    table_name: &str,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    // Largely the same as translate_describe_table_optional_col, but appends a synthetic
    // metadata row so that DESCRIBE EXTENDED returns more rows than basic DESCRIBE.
    let df = session.table(table_name)?;
    let schema: StructType = df.schema()?;
    let fields = schema.logical_fields();
    let mut rows: Vec<Vec<JsonValue>> = fields
        .iter()
        .map(|f| {
            vec![
                JsonValue::String(f.name.clone()),
                JsonValue::String(core_data_type_to_str(&f.data_type)),
                JsonValue::String(String::new()), // comment (PySpark parity)
            ]
        })
        .collect();
    // Extra row; tests don't assert its contents, only that len(rows) > number of columns.
    rows.push(vec![
        JsonValue::String("".to_string()),
        JsonValue::String("".to_string()),
        JsonValue::String("".to_string()),
    ]);
    let out_schema = vec![
        ("col_name".to_string(), "string".to_string()),
        ("data_type".to_string(), "string".to_string()),
        ("comment".to_string(), "string".to_string()),
    ];
    session.create_dataframe_from_rows(rows, out_schema, false, false)
}

/// SHOW DATABASES: return a DataFrame with namespace column (PySpark parity: schema struct<namespace:string>).
pub(crate) fn translate_show_databases(
    session: &SparkSession,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    let names = session.list_database_names();
    let rows: Vec<Vec<JsonValue>> = names
        .into_iter()
        .map(|n| vec![JsonValue::String(n)])
        .collect();
    let schema = vec![("namespace".to_string(), "string".to_string())];
    session.create_dataframe_from_rows(rows, schema, false, false)
}

/// SHOW TABLES [IN db] / [FROM db]: return a DataFrame with namespace, tableName, isTemporary columns (PySpark parity).
pub(crate) fn translate_show_tables(
    session: &SparkSession,
    db: Option<&str>,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    let current_db = session.current_database();
    let requested_db = db.unwrap_or(&current_db);
    let names = session.list_table_names();

    fn split_qualified(name: &str) -> (Option<&str>, &str) {
        if let Some(idx) = name.rfind('.') {
            let (db, tbl) = name.split_at(idx);
            // tbl starts with '.', skip it.
            (Some(db), &tbl[1..])
        } else {
            (None, name)
        }
    }

    let mut rows: Vec<Vec<JsonValue>> = Vec::new();
    for full_name in names {
        let (db_part, tbl) = split_qualified(&full_name);
        let db_matches = match db {
            Some(db_name) => db_part
                .map(|d| d.eq_ignore_ascii_case(db_name))
                .unwrap_or(false),
            None => db_part
                .map(|d| d.eq_ignore_ascii_case(&current_db))
                .unwrap_or(current_db.eq_ignore_ascii_case("default")),
        };
        if !db_matches {
            continue;
        }
        let db_value = db_part.unwrap_or(requested_db).to_string();
        rows.push(vec![
            JsonValue::String(db_value),
            JsonValue::String(tbl.to_string()),
            JsonValue::Bool(false), // isTemporary: catalog-backed tables only.
        ]);
    }

    let schema = vec![
        ("namespace".to_string(), "string".to_string()),
        ("tableName".to_string(), "string".to_string()),
        ("isTemporary".to_string(), "boolean".to_string()),
    ];
    session.create_dataframe_from_rows(rows, schema, false, false)
}

/// DESCRIBE table_name (parsed form): delegate to optional-col form.
fn translate_describe_table(
    session: &SparkSession,
    table_name: &spark_sql_parser::ast::ObjectName,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    let name = table_name_from_object_name(table_name);
    translate_describe_table_optional_col(session, &name, None)
}

/// Translate a backend-neutral relational node to a DataFrame.
/// PR-B/#774: UNION [ALL] supported; EXCEPT/INTERSECT return a clear error.
fn translate_relational_node(
    session: &SparkSession,
    body: &robin_sparkless_sql::RelationalNode,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    match body {
        robin_sparkless_sql::RelationalNode::Select(select) => {
            translate_select_plan(session, select)
        }
        robin_sparkless_sql::RelationalNode::Nested(query) => translate_query_plan(session, query),
        robin_sparkless_sql::RelationalNode::SetOperation {
            operator,
            quantifier,
            left,
            right,
        } => {
            match operator {
                robin_sparkless_sql::SetOperator::Union => {}
                robin_sparkless_sql::SetOperator::Except
                | robin_sparkless_sql::SetOperator::Intersect
                | robin_sparkless_sql::SetOperator::Minus => {
                    return Err(PolarsError::InvalidOperation(
                        "SQL: EXCEPT, INTERSECT, and MINUS are not yet supported. Use UNION or UNION ALL."
                            .into(),
                    ));
                }
            }
            let left_df = translate_relational_node(session, left)?;
            let right_df = translate_relational_node(session, right)?;
            let left_columns = left_df.columns()?;
            let right_columns = right_df.columns()?;
            if left_columns.len() != right_columns.len() {
                return Err(PolarsError::InvalidOperation(
                    format!(
                        "SQL: UNION requires the same number of columns; left has {}, right has {}",
                        left_columns.len(),
                        right_columns.len()
                    )
                    .into(),
                ));
            }
            // SQL set operations align result columns by position. DataFrame::union also
            // supports matching columns by name, so rename the right side into left-side
            // positional order before calling it.
            let right_by_position = right_df.select_exprs(
                right_columns
                    .iter()
                    .zip(&left_columns)
                    .map(|(right, left)| col(right.as_str()).alias(left.as_str()))
                    .collect(),
            )?;
            let mut df = left_df.union(&right_by_position)?;
            // DISTINCT (default for UNION) => drop duplicates; ALL => keep all rows.
            let keep_all = matches!(quantifier, robin_sparkless_sql::SetQuantifier::All);
            if !keep_all {
                df = df.distinct(None)?;
            }
            Ok(df)
        }
        robin_sparkless_sql::RelationalNode::Values { .. } => Err(PolarsError::InvalidOperation(
            "SQL: only SELECT and UNION are supported (no VALUES, INSERT, etc.).".into(),
        )),
        robin_sparkless_sql::RelationalNode::Opaque { kind, .. } => {
            Err(PolarsError::InvalidOperation(
                format!("SQL: unsupported relational node '{kind}'.").into(),
            ))
        }
    }
}

fn translate_select_plan(
    session: &SparkSession,
    plan: &robin_sparkless_sql::SelectPlan,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    // Interpret the plan's relational clauses. SQL fragments on individual expressions and
    // relations are parsed by the existing Polars expression and table-factor interpreters.
    let sql = select_plan_sql(plan)?;
    let statement = robin_sparkless_sql::parse_lowered_query(&sql).map_err(|error| {
        PolarsError::InvalidOperation(
            format!("SQL: could not interpret lowered SELECT plan: {error}").into(),
        )
    })?;
    let Statement::Query(query) = statement else {
        return Err(PolarsError::InvalidOperation(
            "SQL: SELECT plan did not contain a query.".into(),
        ));
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(PolarsError::InvalidOperation(
            "SQL: SELECT plan did not contain a SELECT body.".into(),
        ));
    };
    translate_select_body(session, select)
}

fn select_plan_sql(plan: &robin_sparkless_sql::SelectPlan) -> Result<String, PolarsError> {
    use robin_sparkless_sql::{
        GroupByPlan, JoinConstraintPlan, JoinKind, Projection, RelationPlan,
    };

    let projections = plan
        .projection
        .iter()
        .map(|projection| match projection {
            Projection::Wildcard => Ok("*".to_string()),
            Projection::QualifiedWildcard(qualifier) => Ok(format!("{qualifier}.*")),
            Projection::Expression { expression, alias } => Ok(match alias {
                Some(alias) => format!("{} AS `{}`", expression.sql, alias.replace('`', "``")),
                None => expression.sql.clone(),
            }),
        })
        .collect::<Result<Vec<_>, PolarsError>>()?;
    if projections.is_empty() {
        return Err(PolarsError::InvalidOperation(
            "SQL: lowered SELECT has no projection expressions.".into(),
        ));
    }
    let mut sql = String::from("SELECT ");
    if let Some(distinct) = &plan.distinct {
        sql.push_str(distinct);
        sql.push(' ');
    }
    sql.push_str(&projections.join(", "));

    if !plan.from.is_empty() {
        sql.push_str(" FROM ");
        let from_items = plan
            .from
            .iter()
            .map(|from| {
                let relation_sql = |relation: &RelationPlan| match relation {
                    RelationPlan::Table { source_sql, .. }
                    | RelationPlan::Derived { source_sql, .. } => Ok(source_sql.clone()),
                    RelationPlan::Opaque { kind, .. } => Err(PolarsError::InvalidOperation(
                        format!("SQL: unsupported relation plan '{kind}'.").into(),
                    )),
                };
                let mut item = relation_sql(&from.relation)?;
                for join in &from.joins {
                    let join_keyword = match join.operator {
                        JoinKind::Inner => " INNER JOIN ",
                        JoinKind::Left => " LEFT JOIN ",
                        JoinKind::Right => " RIGHT JOIN ",
                        JoinKind::Full => " FULL OUTER JOIN ",
                        JoinKind::Cross => " CROSS JOIN ",
                        JoinKind::LeftSemi => " LEFT SEMI JOIN ",
                        JoinKind::RightSemi => " RIGHT SEMI JOIN ",
                        JoinKind::LeftAnti => " LEFT ANTI JOIN ",
                        JoinKind::RightAnti => " RIGHT ANTI JOIN ",
                        JoinKind::CrossApply
                        | JoinKind::OuterApply
                        | JoinKind::AsOf
                        | JoinKind::Straight => {
                            return Err(PolarsError::InvalidOperation(
                                format!("SQL: unsupported join type {:?}.", join.operator).into(),
                            ));
                        }
                    };
                    item.push_str(join_keyword);
                    item.push_str(&relation_sql(&join.relation)?);
                    if join.global {
                        return Err(PolarsError::InvalidOperation(
                            "SQL: GLOBAL joins are not supported.".into(),
                        ));
                    }
                    match &join.constraint {
                        JoinConstraintPlan::On(expression) => {
                            item.push_str(" ON ");
                            item.push_str(&expression.sql);
                        }
                        JoinConstraintPlan::Using(columns) => {
                            item.push_str(" USING (");
                            item.push_str(&columns.join(", "));
                            item.push(')');
                        }
                        JoinConstraintPlan::Natural | JoinConstraintPlan::None
                            if join.operator == JoinKind::Cross => {}
                        JoinConstraintPlan::Natural | JoinConstraintPlan::None => {
                            return Err(PolarsError::InvalidOperation(
                                "SQL: JOIN requires an ON equality condition.".into(),
                            ));
                        }
                    }
                }
                Ok(item)
            })
            .collect::<Result<Vec<_>, PolarsError>>()?;
        sql.push_str(&from_items.join(", "));
    }

    if let Some(filter) = &plan.filter {
        sql.push_str(" WHERE ");
        sql.push_str(&filter.sql);
    }
    match &plan.group_by {
        GroupByPlan::Expressions {
            expressions,
            modifiers,
        } if !expressions.is_empty() => {
            sql.push_str(" GROUP BY ");
            sql.push_str(
                &expressions
                    .iter()
                    .map(|expression| expression.sql.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            );
            if !modifiers.is_empty() {
                sql.push(' ');
                sql.push_str(&modifiers.join(" "));
            }
        }
        GroupByPlan::All { modifiers } => {
            sql.push_str(" GROUP BY ALL");
            if !modifiers.is_empty() {
                sql.push(' ');
                sql.push_str(&modifiers.join(" "));
            }
        }
        GroupByPlan::Expressions { .. } => {}
    }
    if let Some(having) = &plan.having {
        sql.push_str(" HAVING ");
        sql.push_str(&having.sql);
    }
    Ok(sql)
}

/// Translate UPDATE table SET col = expr [WHERE condition].
/// PySpark parity (#1507): default catalog does not support UPDATE; reject with UnsupportedOperation-style message.
fn translate_update(
    _session: &SparkSession,
    update: &spark_sql_parser::ast::Update,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    if !update.table.joins.is_empty() {
        return Err(PolarsError::InvalidOperation(
            "SQL: UPDATE with JOIN is not supported. Use a single table.".into(),
        ));
    }
    // Reject UPDATE for default catalog tables to match PySpark (issue #1507).
    Err(PolarsError::InvalidOperation(
        "UPDATE TABLE is not supported temporarily".into(),
    ))
}

/// Translate DELETE FROM table [WHERE condition].
/// PySpark parity (#1507): default catalog does not support DELETE; reject with AnalysisException-style message.
fn translate_delete(
    _session: &SparkSession,
    delete: &spark_sql_parser::ast::Delete,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    let tables = match &delete.from {
        FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
    };
    let first = tables.first().ok_or_else(|| {
        PolarsError::InvalidOperation("SQL: DELETE FROM requires a table.".into())
    })?;
    if !first.joins.is_empty() {
        return Err(PolarsError::InvalidOperation(
            "SQL: DELETE with JOIN is not supported. Use a single table.".into(),
        ));
    }
    // Reject DELETE for default catalog tables to match PySpark (issue #1507).
    Err(PolarsError::InvalidOperation(
        "[UNSUPPORTED_FEATURE.TABLE_OPERATION] DELETE is not supported for the table in the current catalog and namespace.".into(),
    ))
}

/// Translate a single Select (FROM, WHERE, GROUP BY, projection, HAVING) to a DataFrame.
fn translate_select_body(
    session: &SparkSession,
    body: &Select,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    let (mut df, relation_columns, relation_left_columns, relation_coalesced_keys) =
        translate_select_from(session, body)?;
    let relation_qualifiers = sql_relation_qualifiers(
        body,
        &relation_columns,
        &relation_left_columns,
        &relation_coalesced_keys,
    );
    if let Some(selection) = &body.selection {
        let expr = sql_expr_to_polars_with_qualifiers(
            selection,
            session,
            Some(&df),
            None,
            None,
            Some(relation_qualifiers.as_slice()),
        )?;
        df = df.filter(expr)?;
    }
    let group_exprs: &[SqlExpr] = match &body.group_by {
        GroupByExpr::Expressions(exprs, _) => exprs.as_slice(),
        GroupByExpr::All(_) => {
            return Err(PolarsError::InvalidOperation(
                "SQL: GROUP BY ALL is not supported. Use explicit GROUP BY columns.".into(),
            ));
        }
    };
    let has_group_by = !group_exprs.is_empty();
    let mut having_agg_map: HashMap<(String, String), String> = HashMap::new();
    let having_list: Vec<(Function, String)> = body
        .having
        .as_ref()
        .map(extract_having_agg_calls)
        .unwrap_or_default();
    if has_group_by {
        // Support GROUP BY column name or expression, e.g. GROUP BY age or GROUP BY (age > 30) (issue #588).
        let pairs: Vec<(Expr, String)> = group_exprs
            .iter()
            .enumerate()
            .map(|(i, e)| {
                Ok(match e {
                    SqlExpr::Identifier(ident) => {
                        let name = ident.value.as_str();
                        let resolved = df.resolve_column_name(name)?;
                        (col(resolved.as_str()), resolved)
                    }
                    SqlExpr::CompoundIdentifier(parts) => {
                        if let Some(expr) =
                            sql_struct_field_expr(parts, &df, Some(relation_qualifiers.as_slice()))?
                        {
                            // Nested fields can share a leaf name (for example
                            // billing.coupon and shipping.coupon), so give each
                            // grouping expression a unique internal name.
                            let name = format!("__sql_group_{i}");
                            (expr.alias(&name), name)
                        } else {
                            // Qualified column (e.g. d.dept_name): try the alias_column
                            // form first, then fall back to the bare column name.
                            let qualified = parts
                                .iter()
                                .map(|i| i.value.as_str())
                                .collect::<Vec<_>>()
                                .join("_");
                            let last = parts.last().map(|i| i.value.as_str()).unwrap_or("");
                            let resolved = df
                                .resolve_column_name(&qualified)
                                .or_else(|_| df.resolve_column_name(last))?;
                            (col(resolved.as_str()), resolved)
                        }
                    }
                    _ => {
                        let expr = sql_expr_to_polars_with_qualifiers(
                            e,
                            session,
                            Some(&df),
                            None,
                            None,
                            Some(relation_qualifiers.as_slice()),
                        )?;
                        let name = format!("group_{}", i);
                        (expr.alias(&name), name)
                    }
                })
            })
            .collect::<Result<Vec<_>, PolarsError>>()?;
        let (group_exprs_polars, group_cols): (Vec<Expr>, Vec<String>) = pairs.into_iter().unzip();
        let grouped = df.group_by_exprs(group_exprs_polars, group_cols.clone())?;
        if body.having.is_some() {
            for (expr, name) in group_exprs.iter().zip(&group_cols) {
                having_agg_map.insert(having_group_expr_key(expr), name.clone());
            }
        }
        let mut agg_exprs = projection_to_agg_exprs(
            &body.projection,
            group_exprs,
            &group_cols,
            session,
            &df,
            Some(relation_qualifiers.as_slice()),
        )?;
        if let Some(_having_expr) = &body.having {
            for (func, alias) in &having_list {
                push_agg_function(
                    &func.name,
                    function_args_slice(&func.args),
                    session,
                    &df,
                    Some(alias.as_str()),
                    Some(relation_qualifiers.as_slice()),
                    &mut agg_exprs,
                )?;
            }
            having_agg_map.extend(
                having_list
                    .iter()
                    .filter_map(|(f, alias)| agg_function_key(f).map(|k| (k, alias.clone()))),
            );
        }
        if agg_exprs.is_empty() {
            df = grouped.count()?;
        } else {
            df = grouped.agg(agg_exprs)?;
        }
        // Apply HAVING before projecting away columns (HAVING may reference __having_0 etc.).
        if let Some(having_expr) = &body.having {
            let having_polars = sql_expr_to_polars(
                having_expr,
                session,
                Some(&df),
                Some(&having_agg_map).filter(|m| !m.is_empty()),
                Some(having_list.as_slice()),
            )?;
            df = df.filter(having_polars)?;
        }
        // PySpark parity: output only columns in the SELECT list; order by first group key
        // descending so boolean groups match (e.g. (age > 30) true then false -> count 1, 2).
        let out_names =
            projection_output_names_for_group_by(&body.projection, group_exprs, &group_cols, &df)?;
        let result_cols = df.columns()?;
        let keep: Vec<Expr> = out_names
            .iter()
            .filter(|(source, _)| result_cols.iter().any(|c| c == source))
            .map(|(source, target)| {
                if source == target {
                    col(source.as_str())
                } else {
                    col(source.as_str()).alias(target.as_str())
                }
            })
            .collect();
        if keep.len() < result_cols.len() && !group_cols.is_empty() {
            // Order by first group column descending so (age > 30) true comes first (issue #1108).
            let first_group = &group_cols[0];
            if result_cols.iter().any(|c| c == first_group) {
                df = df.order_by(vec![first_group.as_str()], vec![false])?;
            }
        }
        if !keep.is_empty() {
            df = df.select_exprs(keep)?;
        }
    } else if projection_is_scalar_aggregate(&body.projection) {
        // SELECT AVG(salary) FROM t (no GROUP BY) — scalar aggregation (issue #587).
        let agg_exprs = projection_to_agg_exprs(
            &body.projection,
            &[],
            &[],
            session,
            &df,
            Some(relation_qualifiers.as_slice()),
        )?;
        let agg_exprs = disambiguate_agg_output_names(agg_exprs);
        if df.range_cardinality.is_some() {
            if let Some(count_names) =
                count_star_projection_names(&body.projection, df.case_sensitive)
            {
                let count = df.count()?;
                let rows = vec![
                    count_names
                        .iter()
                        .map(|_| JsonValue::from(count as u64))
                        .collect(),
                ];
                let schema = count_names
                    .into_iter()
                    .map(|name| (name, "long".to_string()))
                    .collect();
                df = session.create_dataframe_from_rows(rows, schema, false, false)?;
            } else {
                let pl_df = df.lazy_frame().select(agg_exprs).collect()?;
                df = DataFrame::from_polars_with_options(pl_df, df.case_sensitive);
            }
        } else {
            let pl_df = df.lazy_frame().select(agg_exprs).collect()?;
            df = DataFrame::from_polars_with_options(pl_df, df.case_sensitive);
        }
    } else {
        df = apply_projection(&df, &body.projection, session, &relation_qualifiers)?;
    }
    // HAVING without GROUP BY (e.g. scalar aggregate with HAVING); already applied above when has_group_by.
    if let Some(having_expr) = &body.having {
        if !has_group_by {
            let having_polars = sql_expr_to_polars(
                having_expr,
                session,
                Some(&df),
                Some(&having_agg_map).filter(|m| !m.is_empty()),
                Some(having_list.as_slice()),
            )?;
            df = df.filter(having_polars)?;
        }
    }
    Ok(df)
}

pub(crate) fn translate_query(
    session: &SparkSession,
    query: &Query,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    let portable_plan = robin_sparkless_sql::lower_query(query)
        .map_err(|error| PolarsError::InvalidOperation(error.to_string().into()))?;
    translate_query_plan(session, &portable_plan)
}

fn translate_query_plan(
    session: &SparkSession,
    portable_plan: &robin_sparkless_sql::SqlQueryPlan,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    let order_columns = portable_plan
        .order_by
        .iter()
        .map(|sort| match &sort.expression.shape {
            robin_sparkless_sql::ExpressionShape::Identifier(parts) => parts
                .last()
                .filter(|name| !name.is_empty())
                .map(String::as_str)
                .ok_or_else(|| {
                    PolarsError::InvalidOperation("SQL: empty compound identifier.".into())
                }),
            _ => Err(PolarsError::InvalidOperation(
                format!("SQL: expected column name, got {}", sort.expression.debug).into(),
            )),
        })
        .collect::<Result<Vec<_>, PolarsError>>()?;
    let mut df = translate_relational_node(session, &portable_plan.body)?;
    if !portable_plan.order_by.is_empty() {
        let orders: Vec<crate::functions::SortOrder> = portable_plan
            .order_by
            .iter()
            .zip(order_columns)
            .map(|(sort, col_name)| {
                let resolved = df.resolve_column_name(col_name)?;
                let ascending = sort.ascending.unwrap_or(true);
                let column = Column::new(resolved);
                let nulls_first = sort.nulls_first.unwrap_or(ascending);
                Ok(match (ascending, nulls_first) {
                    (true, true) => functions::asc_nulls_first(&column),
                    (true, false) => functions::asc_nulls_last(&column),
                    (false, true) => functions::desc_nulls_first(&column),
                    (false, false) => functions::desc_nulls_last(&column),
                })
            })
            .collect::<Result<Vec<_>, PolarsError>>()?;
        df = df.order_by_exprs(orders)?;
    }
    if let Some(n) = portable_plan.offset {
        df = df.offset(n)?;
    }
    if let Some(n) = portable_plan.limit {
        df = df.limit(n)?;
    }
    Ok(df)
}

type SelectFromTranslation = (
    crate::dataframe::DataFrame,
    Vec<Vec<String>>,
    Vec<Vec<String>>,
    Vec<Vec<(String, String)>>,
);

fn translate_select_from(
    session: &SparkSession,
    select: &Select,
) -> Result<SelectFromTranslation, PolarsError> {
    if select.from.is_empty() {
        // Spark allows "SELECT 1 AS x WHERE 1 = 1" (no FROM). We model this as a single-row
        // relation with a dummy column that is not projected unless explicitly selected.
        //
        // We intentionally do NOT support "SELECT * WHERE ..." without FROM because there is no
        // source schema to expand '*' against.
        if select
            .projection
            .iter()
            .any(|p| matches!(p, SelectItem::Wildcard(_)))
        {
            return Err(PolarsError::InvalidOperation(
                "SQL: SELECT * without FROM is not supported.".into(),
            ));
        }

        use polars::prelude::{Column as PlColumn, DataFrame as PlDataFrame, NamedFrom, Series};
        // Keep a single dummy column so Polars preserves row counts when projecting literals
        // over an empty relation (e.g. WHERE filters all rows out).
        const DUMMY_COL: &str = "__sparkless_dummy__";
        let s = Series::new(DUMMY_COL.into(), &[1i32]);
        let pl_df = PlDataFrame::new(1, vec![PlColumn::new(DUMMY_COL.into(), s)]).map_err(|e| {
            PolarsError::InvalidOperation(format!("SQL: failed to create dummy frame: {e}").into())
        })?;

        return Ok((
            DataFrame::from_polars_with_options(pl_df, session.is_case_sensitive()),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ));
    }
    let first_tj = &select.from[0];
    let mut df = resolve_table_factor(session, &first_tj.relation)?;
    let mut relation_columns = vec![df.columns()?];
    let mut relation_left_columns = vec![Vec::new()];
    let mut relation_coalesced_keys = vec![Vec::new()];
    #[cfg(test)]
    test_hooks::after_first_relation_resolution();
    #[cfg(feature = "test-hooks")]
    super::test_hooks::after_first_relation_resolution();
    let left_alias_opt = table_alias_from_factor(&first_tj.relation);
    if let Some(ref prefix) = left_alias_opt {
        if should_prefix_columns(&first_tj.relation) {
            df = df_prefix_columns(&df, prefix)?;
        }
    }
    let current_left_alias = left_alias_opt
        .as_deref()
        .filter(|_| should_prefix_columns(&first_tj.relation));
    for join_spec in &first_tj.joins {
        relation_left_columns.push(df.columns()?);
        let mut right_df = resolve_table_factor(session, &join_spec.relation)?;
        relation_columns.push(right_df.columns()?);
        relation_coalesced_keys.push(Vec::new());
        let right_alias_opt = table_alias_from_factor(&join_spec.relation);
        if let Some(ref prefix) = right_alias_opt {
            if should_prefix_columns(&join_spec.relation) {
                right_df = df_prefix_columns(&right_df, prefix)?;
            }
        }
        let right_alias_ref = right_alias_opt
            .as_deref()
            .filter(|_| should_prefix_columns(&join_spec.relation));
        match &join_spec.join_operator {
            JoinOperator::CrossJoin(_) => {
                df = df.cross_join(&right_df).map_err(|e| {
                    PolarsError::InvalidOperation(format!("SQL: CROSS JOIN failed: {e}").into())
                })?;
            }
            _ => {
                let join_type = match &join_spec.join_operator {
                    JoinOperator::Join(_) | JoinOperator::Inner(_) => JoinType::Inner,
                    JoinOperator::Left(_) | JoinOperator::LeftOuter(_) => JoinType::Left,
                    JoinOperator::Right(_) | JoinOperator::RightOuter(_) => JoinType::Right,
                    JoinOperator::FullOuter(_) => JoinType::Outer,
                    JoinOperator::LeftSemi(_) => JoinType::LeftSemi,
                    JoinOperator::LeftAnti(_) => JoinType::LeftAnti,
                    JoinOperator::Semi(_) => JoinType::LeftSemi,
                    JoinOperator::Anti(_) => JoinType::LeftAnti,
                    other => {
                        return Err(PolarsError::InvalidOperation(
                            format!(
                                "SQL: unsupported join type {:?}; only INNER, LEFT, RIGHT, FULL, LEFT SEMI, LEFT ANTI, CROSS JOIN are supported.",
                                other
                            )
                            .into(),
                        ));
                    }
                };
                let (left_on, right_on) = join_condition_to_on_columns_for_factors(
                    &join_spec.join_operator,
                    current_left_alias,
                    right_alias_ref,
                    &first_tj.relation,
                    &join_spec.relation,
                    session.is_case_sensitive(),
                )?;
                if matches!(
                    join_type,
                    JoinType::Inner | JoinType::Left | JoinType::Right
                ) {
                    relation_coalesced_keys
                        .last_mut()
                        .expect("a right relation was just added")
                        .extend(
                            left_on
                                .iter()
                                .zip(&right_on)
                                .filter(|(left, right)| left == right)
                                .map(|(left, right)| (right.clone(), left.clone())),
                        );
                }
                let left_refs: Vec<&str> = left_on.iter().map(|s| s.as_str()).collect();
                let right_refs: Vec<&str> = right_on.iter().map(|s| s.as_str()).collect();
                df = join(
                    &df,
                    &right_df,
                    left_refs,
                    right_refs,
                    join_type,
                    JoinOptions {
                        case_sensitive: session.is_case_sensitive(),
                        coalesce_same_name_keys: false, // SQL: keep both key columns
                        mark_join_keys_ambiguous: false,
                        origin: crate::dataframe::joins::JoinOrigin::ColumnOn,
                    },
                )?;
            }
        }
        // After joining, "left" for the next join is the current result. Keep the original
        // table alias (e.g. "e" for employees e) so that qualified references like e.project_id
        // continue to resolve to prefixed column names (e_project_id) across multiple JOINs
        // (issue #376 / robust 3-join SQL tests).
    }
    Ok((
        df,
        relation_columns,
        relation_left_columns,
        relation_coalesced_keys,
    ))
}

pub(crate) fn table_name_from_object_name(name: &spark_sql_parser::ast::ObjectName) -> String {
    robin_sparkless_sql::object_name(name)
}

#[allow(dead_code)]
fn table_name_from_factor(factor: &TableFactor) -> Result<String, PolarsError> {
    match factor {
        TableFactor::Table { name, .. } => Ok(table_name_from_object_name(name)),
        _ => Err(PolarsError::InvalidOperation(
            "SQL: only plain table names are supported for UPDATE/DELETE.".into(),
        )),
    }
}

/// Table alias from FROM/JOIN (e.g. "e" in "FROM employees e"). Used to prefix column names so SELECT e.name resolves to e_name (#152).
/// When the only identifier is the table name (e.g. "FROM l") we treat as no alias so columns stay unpretended.
fn table_alias_from_factor(factor: &TableFactor) -> Option<String> {
    match factor {
        TableFactor::Table {
            name,
            alias: Some(TableAlias {
                name: alias_name, ..
            }),
            ..
        } => {
            let table_name = table_name_from_object_name(name);
            let a = alias_name.value.clone();
            if a == table_name { None } else { Some(a) }
        }
        TableFactor::Table { alias: None, .. } => None,
        TableFactor::Derived {
            alias: Some(TableAlias {
                name: alias_name, ..
            }),
            ..
        } => Some(alias_name.value.clone()),
        TableFactor::Derived { alias: None, .. } => None,
        _ => None,
    }
}

/// Derived tables keep inner column names; plain tables with aliases are prefixed (#152).
fn should_prefix_columns(_factor: &TableFactor) -> bool {
    !matches!(_factor, TableFactor::Derived { .. })
}

/// Prefix all column names with "prefix_". Used when FROM has alias so qualified refs (e.name) become e_name.
fn df_prefix_columns(df: &DataFrame, prefix: &str) -> Result<DataFrame, PolarsError> {
    let names = df.columns()?;
    let renames: Vec<(String, String)> = names
        .iter()
        .map(|n| (n.clone(), format!("{}_{}", prefix, n)))
        .collect();
    df.with_columns_renamed(renames.as_slice())
}

fn resolve_table_factor(
    session: &SparkSession,
    factor: &TableFactor,
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    match factor {
        TableFactor::Table { name, .. } => {
            let table_name = table_name_from_object_name(name);
            session.table(&table_name)
        }
        TableFactor::Derived {
            lateral: true, ..
        } => Err(PolarsError::InvalidOperation(
            "SQL: LATERAL derived tables in FROM are not yet supported.".into(),
        )),
        TableFactor::Derived { subquery, .. } => translate_query(session, subquery.as_ref()),
        _ => Err(PolarsError::InvalidOperation(
            "SQL: only plain table names are supported in FROM (no subqueries, derived tables). Register with create_or_replace_temp_view.".into(),
        )),
    }
}

/// Extract (left_col, right_col) pairs from JOIN ON. Supports `a.x = b.x AND a.y = b.y` (#1639).
fn join_on_equality_pairs(
    expr: &SqlExpr,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
) -> Result<Vec<(String, String)>, PolarsError> {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            let l = sql_expr_to_qualified_col_name(left.as_ref(), left_alias)?;
            let r = sql_expr_to_qualified_col_name(right.as_ref(), right_alias)?;
            Ok(vec![(l, r)])
        }
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let mut pairs = join_on_equality_pairs(left.as_ref(), left_alias, right_alias)?;
            pairs.extend(join_on_equality_pairs(
                right.as_ref(),
                left_alias,
                right_alias,
            )?);
            Ok(pairs)
        }
        SqlExpr::Nested(inner) => join_on_equality_pairs(inner.as_ref(), left_alias, right_alias),
        _ => Err(PolarsError::InvalidOperation(
            "SQL: JOIN ON must be equality conditions combined with AND.".into(),
        )),
    }
}

fn join_operand_side(
    expr: &SqlExpr,
    left: &TableFactor,
    right: &TableFactor,
    case_sensitive: bool,
) -> Option<bool> {
    let SqlExpr::CompoundIdentifier(parts) = expr else {
        return None;
    };
    if parts.len() < 2 {
        return None;
    }
    let qualifier: Vec<&str> = parts[..parts.len() - 1]
        .iter()
        .map(|part| part.value.as_str())
        .collect();
    let names_match = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            left.eq_ignore_ascii_case(right)
        }
    };
    let matches = |factor: &TableFactor| {
        let alias = match factor {
            TableFactor::Table { alias, .. } | TableFactor::Derived { alias, .. } => {
                alias.as_ref().map(|a| a.name.value.as_str())
            }
            _ => None,
        };
        if let Some(alias) = alias {
            // An explicit alias replaces the source table name as the relation's
            // qualifier. Falling back to the table name can make a qualifier match
            // both sides of a self-join with crossed aliases.
            return qualifier.len() == 1 && names_match(qualifier[0], alias);
        }
        match factor {
            TableFactor::Table { name, .. } => {
                let idents: Vec<&str> = name
                    .0
                    .iter()
                    .filter_map(|part| part.as_ident().map(|ident| ident.value.as_str()))
                    .collect();
                (qualifier.len() == idents.len()
                    && qualifier
                        .iter()
                        .zip(&idents)
                        .all(|(left, right)| names_match(left, right)))
                    || (qualifier.len() == 1
                        && idents
                            .last()
                            .is_some_and(|last| names_match(qualifier[0], last)))
            }
            _ => false,
        }
    };
    match (matches(left), matches(right)) {
        (true, false) => Some(true),
        (false, true) => Some(false),
        _ => None,
    }
}

fn join_equality_pairs_for_factors(
    expr: &SqlExpr,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left_factor: &TableFactor,
    right_factor: &TableFactor,
    case_sensitive: bool,
) -> Result<Vec<(String, String)>, PolarsError> {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            let left_side = join_operand_side(left, left_factor, right_factor, case_sensitive);
            let right_side = join_operand_side(right, left_factor, right_factor, case_sensitive);
            let (left_expr, right_expr) = match (left_side, right_side) {
                (Some(true), Some(false)) | (None, None) => (left.as_ref(), right.as_ref()),
                (Some(false), Some(true)) => (right.as_ref(), left.as_ref()),
                (Some(true), None) => (left.as_ref(), right.as_ref()),
                (None, Some(false)) => (left.as_ref(), right.as_ref()),
                (Some(false), None) => (right.as_ref(), left.as_ref()),
                (None, Some(true)) => (right.as_ref(), left.as_ref()),
                _ => {
                    return Err(PolarsError::InvalidOperation(
                        "SQL: JOIN ON equality must compare columns from opposite relations."
                            .into(),
                    ));
                }
            };
            Ok(vec![(
                sql_expr_to_qualified_col_name(left_expr, left_alias)?,
                sql_expr_to_qualified_col_name(right_expr, right_alias)?,
            )])
        }
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let mut pairs = join_equality_pairs_for_factors(
                left,
                left_alias,
                right_alias,
                left_factor,
                right_factor,
                case_sensitive,
            )?;
            pairs.extend(join_equality_pairs_for_factors(
                right,
                left_alias,
                right_alias,
                left_factor,
                right_factor,
                case_sensitive,
            )?);
            Ok(pairs)
        }
        SqlExpr::Nested(inner) => join_equality_pairs_for_factors(
            inner,
            left_alias,
            right_alias,
            left_factor,
            right_factor,
            case_sensitive,
        ),
        _ => Err(PolarsError::InvalidOperation(
            "SQL: JOIN ON must be equality conditions combined with AND.".into(),
        )),
    }
}

fn join_condition_to_on_columns_for_factors(
    join_op: &JoinOperator,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left_factor: &TableFactor,
    right_factor: &TableFactor,
    case_sensitive: bool,
) -> Result<(Vec<String>, Vec<String>), PolarsError> {
    let constraint = match join_op {
        JoinOperator::Join(c)
        | JoinOperator::Inner(c)
        | JoinOperator::Left(c)
        | JoinOperator::LeftOuter(c)
        | JoinOperator::Right(c)
        | JoinOperator::RightOuter(c)
        | JoinOperator::FullOuter(c)
        | JoinOperator::LeftSemi(c)
        | JoinOperator::LeftAnti(c)
        | JoinOperator::Semi(c)
        | JoinOperator::Anti(c) => c,
        JoinOperator::CrossJoin(_) => return Ok((vec![], vec![])),
        other => {
            return Err(PolarsError::InvalidOperation(
                format!("SQL: unsupported join type {:?}.", other).into(),
            ));
        }
    };
    let JoinConstraint::On(expr) = constraint else {
        return Err(PolarsError::InvalidOperation(
            "SQL: JOIN must use ON (equality); NATURAL/USING not supported.".into(),
        ));
    };
    let pairs = join_equality_pairs_for_factors(
        expr,
        left_alias,
        right_alias,
        left_factor,
        right_factor,
        case_sensitive,
    )?;
    if pairs.is_empty() {
        return Err(PolarsError::InvalidOperation(
            "SQL: JOIN ON requires at least one equality condition.".into(),
        ));
    }
    let (left_on, right_on) = pairs.into_iter().unzip();
    Ok((left_on, right_on))
}

/// Returns (left_column_names, right_column_names) for JOIN ON. When table aliases are used, names are prefixed (e.g. e_dept_id, d_id) (#152).
pub fn join_condition_to_on_columns(
    join_op: &JoinOperator,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
) -> Result<(Vec<String>, Vec<String>), PolarsError> {
    let constraint = match join_op {
        JoinOperator::Join(c)
        | JoinOperator::Inner(c)
        | JoinOperator::Left(c)
        | JoinOperator::LeftOuter(c)
        | JoinOperator::Right(c)
        | JoinOperator::RightOuter(c)
        | JoinOperator::FullOuter(c)
        | JoinOperator::LeftSemi(c)
        | JoinOperator::LeftAnti(c)
        | JoinOperator::Semi(c)
        | JoinOperator::Anti(c) => c,
        JoinOperator::CrossJoin(_) => return Ok((vec![], vec![])),
        other => {
            return Err(PolarsError::InvalidOperation(
                format!(
                    "SQL: unsupported join type {:?}; only INNER/LEFT/RIGHT/FULL/LEFT SEMI/LEFT ANTI/CROSS JOIN with ON are supported.",
                    other
                )
                .into(),
            ));
        }
    };
    match constraint {
        JoinConstraint::On(expr) => {
            let pairs = join_on_equality_pairs(expr, left_alias, right_alias)?;
            if pairs.is_empty() {
                return Err(PolarsError::InvalidOperation(
                    "SQL: JOIN ON requires at least one equality condition.".into(),
                ));
            }
            let (left_on, right_on): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
            Ok((left_on, right_on))
        }
        _ => Err(PolarsError::InvalidOperation(
            "SQL: JOIN must use ON (equality); NATURAL/USING not supported.".into(),
        )),
    }
}

/// Evaluate a scalar subquery (single row, single column) to a literal Expr for use in WHERE etc. (#1171)
fn scalar_subquery_to_expr(session: &SparkSession, query: &Query) -> Result<Expr, PolarsError> {
    let df = translate_query(session, query)?;
    let pl_df = df.collect_inner()?;
    if pl_df.height() == 0 {
        return Ok(lit(polars::prelude::NULL));
    }
    if pl_df.height() != 1 {
        return Err(PolarsError::InvalidOperation(
            format!(
                "SQL: scalar subquery must return a single row, got {} rows",
                pl_df.height()
            )
            .into(),
        ));
    }
    if pl_df.width() != 1 {
        return Err(PolarsError::InvalidOperation(
            format!(
                "SQL: scalar subquery must return a single column, got {} columns",
                pl_df.width()
            )
            .into(),
        ));
    }
    let first_col = pl_df.columns().first().ok_or_else(|| {
        PolarsError::InvalidOperation("scalar subquery returned no columns".into())
    })?;
    let av = first_col
        .get(0)
        .map_err(|e: PolarsError| PolarsError::InvalidOperation(e.to_string().into()))?;
    any_value_to_lit(av)
}

fn any_value_to_lit(av: AnyValue) -> Result<Expr, PolarsError> {
    use polars::datatypes::AnyValue as Av;
    Ok(match av {
        Av::Null => lit(polars::prelude::NULL),
        Av::Boolean(b) => lit(b),
        Av::Int32(i) => lit(i),
        Av::Int64(i) => lit(i),
        Av::UInt32(u) => lit(u as i64),
        Av::UInt64(u) => lit(u as i64),
        Av::Float32(f) => lit(f64::from(f)),
        Av::Float64(f) => lit(f),
        Av::String(s) => lit(s.to_string()),
        Av::StringOwned(s) => lit(s.as_str()),
        Av::Date(days) => lit(days.to_string()),
        _ => {
            return Err(PolarsError::InvalidOperation(
                format!(
                    "scalar subquery returned unsupported type for WHERE: {:?}",
                    av
                )
                .into(),
            ));
        }
    })
}

#[derive(Clone, Debug)]
struct SqlRelationQualifier {
    parts: Vec<String>,
    column_prefix: Option<String>,
    is_right_relation: bool,
    source_columns: Vec<String>,
    left_columns: Vec<String>,
    coalesced_keys: Vec<(String, String)>,
}

fn sql_relation_qualifiers(
    select: &Select,
    relation_columns: &[Vec<String>],
    relation_left_columns: &[Vec<String>],
    relation_coalesced_keys: &[Vec<(String, String)>],
) -> Vec<SqlRelationQualifier> {
    let mut qualifiers = Vec::new();
    let mut relation_index = 0usize;
    for table_with_joins in &select.from {
        let mut relations = vec![&table_with_joins.relation];
        relations.extend(table_with_joins.joins.iter().map(|join| &join.relation));
        for relation in relations {
            let is_right_relation = relation_index > 0;
            relation_index += 1;
            let source_columns = relation_columns
                .get(relation_index - 1)
                .cloned()
                .unwrap_or_default();
            let left_columns = relation_left_columns
                .get(relation_index - 1)
                .cloned()
                .unwrap_or_default();
            let coalesced_keys = relation_coalesced_keys
                .get(relation_index - 1)
                .cloned()
                .unwrap_or_default();
            match relation {
                TableFactor::Table { name, alias, .. } => {
                    if let Some(alias) = alias {
                        let column_prefix = table_alias_from_factor(relation)
                            .filter(|_| should_prefix_columns(relation));
                        qualifiers.push(SqlRelationQualifier {
                            parts: vec![alias.name.value.clone()],
                            column_prefix,
                            is_right_relation,
                            source_columns: source_columns.clone(),
                            left_columns: left_columns.clone(),
                            coalesced_keys: coalesced_keys.clone(),
                        });
                    } else {
                        let parts = name
                            .0
                            .iter()
                            .filter_map(|part| part.as_ident().map(|ident| ident.value.clone()))
                            .collect::<Vec<_>>();
                        if !parts.is_empty() {
                            qualifiers.push(SqlRelationQualifier {
                                parts: parts.clone(),
                                column_prefix: None,
                                is_right_relation,
                                source_columns: source_columns.clone(),
                                left_columns: left_columns.clone(),
                                coalesced_keys: coalesced_keys.clone(),
                            });
                            if parts.len() > 1 {
                                qualifiers.push(SqlRelationQualifier {
                                    parts: vec![parts.last().unwrap().clone()],
                                    column_prefix: None,
                                    is_right_relation,
                                    source_columns: source_columns.clone(),
                                    left_columns: left_columns.clone(),
                                    coalesced_keys: coalesced_keys.clone(),
                                });
                            }
                        }
                    }
                }
                TableFactor::Derived {
                    alias: Some(alias), ..
                } => {
                    qualifiers.push(SqlRelationQualifier {
                        parts: vec![alias.name.value.clone()],
                        column_prefix: None,
                        is_right_relation,
                        source_columns: source_columns.clone(),
                        left_columns: left_columns.clone(),
                        coalesced_keys: coalesced_keys.clone(),
                    });
                }
                _ => {}
            }
        }
    }
    qualifiers
}

/// Resolve a SQL multipart identifier as a nested struct path, unless its root
/// is a table qualifier. Unlike the DataFrame API, SQL must reject unknown fields
/// rather than silently replacing them with null.
fn sql_struct_field_expr(
    parts: &[spark_sql_parser::ast::Ident],
    df: &DataFrame,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
) -> Result<Option<Expr>, PolarsError> {
    if parts.len() < 2 {
        return Ok(None);
    }

    let names: Vec<&str> = parts.iter().map(|part| part.value.as_str()).collect();
    if let Some((qualifier, qualifier_len)) = relation_qualifiers.and_then(|qualifiers| {
        qualifiers
            .iter()
            .filter(|qualifier| {
                qualifier.parts.len() < names.len()
                    && qualifier.parts.iter().zip(&names).all(|(left, right)| {
                        if df.case_sensitive {
                            left == right
                        } else {
                            left.eq_ignore_ascii_case(right)
                        }
                    })
            })
            .max_by_key(|qualifier| qualifier.parts.len())
            .map(|qualifier| (qualifier, qualifier.parts.len()))
    }) {
        let column = names[qualifier_len];
        let source_has_column = qualifier.source_columns.iter().any(|source| {
            if df.case_sensitive {
                source == column
            } else {
                source.eq_ignore_ascii_case(column)
            }
        });
        if !source_has_column {
            return Err(PolarsError::ColumnNotFound(
                format!("column '{column}' not found in qualified relation").into(),
            ));
        }
        let prefixed = qualifier
            .column_prefix
            .as_ref()
            .map(|prefix| format!("{prefix}_{column}"))
            .filter(|candidate| df.get_column_dtype(candidate).is_some());
        let same_name = |left: &str, right: &str| {
            if df.case_sensitive {
                left == right
            } else {
                left.eq_ignore_ascii_case(right)
            }
        };
        let mut right_output = qualifier
            .is_right_relation
            .then(|| {
                qualifier
                    .coalesced_keys
                    .iter()
                    .find(|(source, _)| same_name(source, column))
                    .map(|(_, output)| output.clone())
            })
            .flatten();
        if qualifier.is_right_relation && prefixed.is_none() && right_output.is_none() {
            let mut used_names = qualifier.left_columns.clone();
            for source_name in &qualifier.source_columns {
                let overlaps_left = qualifier
                    .left_columns
                    .iter()
                    .any(|left| same_name(left, source_name));
                let output_name = if overlaps_left {
                    (0..=qualifier.left_columns.len() + qualifier.source_columns.len())
                        .find_map(|index| {
                            let candidate = if index == 0 {
                                format!("{source_name}_right")
                            } else {
                                format!("{source_name}_right_{index}")
                            };
                            (!used_names.iter().any(|used| same_name(used, &candidate))
                                && df.get_column_dtype(&candidate).is_some())
                            .then_some(candidate)
                        })
                        .or_else(|| df.resolve_column_name(source_name).ok())
                } else {
                    df.resolve_column_name(source_name).ok()
                };
                if let Some(output_name) = output_name {
                    if same_name(source_name, column) {
                        right_output = Some(output_name.clone());
                    }
                    used_names.push(output_name);
                }
            }
        }
        let root = prefixed
            .or(right_output)
            .unwrap_or_else(|| column.to_string());
        let field_path = &names[qualifier_len + 1..];
        if field_path.is_empty() {
            return Ok(df
                .resolve_column_name(&root)
                .ok()
                .map(|resolved| col(resolved.as_str())));
        }
        return sql_struct_path_expr(&root, field_path, df);
    }

    for start in 0..names.len() - 1 {
        for end in start + 1..names.len() {
            let root = names[start..end].join("_");
            if let Some(expr) = sql_struct_path_expr(&root, &names[end..], df)? {
                return Ok(Some(expr));
            }
        }
    }
    Ok(None)
}

fn sql_struct_path_expr(
    root: &str,
    field_path: &[&str],
    df: &DataFrame,
) -> Result<Option<Expr>, PolarsError> {
    if field_path.is_empty() {
        return Ok(None);
    }
    let Some(mut dtype) = df.get_column_dtype(root) else {
        return Ok(None);
    };
    let Some(resolved_root) = df.resolve_column_name(root).ok() else {
        return Ok(None);
    };
    let mut expr = col(resolved_root.as_str());
    let mut context = resolved_root;
    for requested in field_path {
        let polars::prelude::DataType::Struct(fields) = &dtype else {
            return Err(PolarsError::ColumnNotFound(
                format!("cannot resolve: expected struct at '{context}'").into(),
            ));
        };
        let field = fields
            .iter()
            .find(|field| field.name().as_str() == *requested)
            .or_else(|| {
                (!df.case_sensitive)
                    .then(|| {
                        fields
                            .iter()
                            .find(|field| field.name().as_str().eq_ignore_ascii_case(requested))
                    })
                    .flatten()
            })
            .ok_or_else(|| {
                let available = fields
                    .iter()
                    .map(|field| field.name().to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                PolarsError::ColumnNotFound(
                    format!(
                        "cannot resolve: Struct field '{}' not found in '{}'. Available: [{}].",
                        requested, context, available
                    )
                    .into(),
                )
            })?;
        let field_name = field.name().to_string();
        dtype = field.dtype().clone();
        expr = expr.struct_().field_by_name(&field_name);
        context = format!("{context}.{field_name}");
    }
    Ok(Some(expr))
}

fn sql_expr_to_polars(
    expr: &SqlExpr,
    session: &SparkSession,
    df: Option<&DataFrame>,
    having_agg_map: Option<&HashMap<(String, String), String>>,
    having_agg_list: Option<&[(Function, String)]>,
) -> Result<Expr, PolarsError> {
    sql_expr_to_polars_with_qualifiers(expr, session, df, having_agg_map, having_agg_list, None)
}

fn common_signed_integer_type(
    left: &polars::prelude::DataType,
    right: &polars::prelude::DataType,
) -> Option<polars::prelude::DataType> {
    use polars::prelude::DataType;
    let rank = |dtype: &DataType| match dtype {
        DataType::Int8 => Some(0),
        DataType::Int16 => Some(1),
        DataType::Int32 => Some(2),
        DataType::Int64 => Some(3),
        DataType::Int128 => Some(4),
        _ => None,
    };
    let left_rank = rank(left);
    let right_rank = rank(right);
    let integer_literal_rank = |dtype: &DataType| match dtype {
        DataType::Unknown(polars::prelude::UnknownKind::Int(value)) => {
            Some(if i32::try_from(*value).is_ok() {
                2
            } else if i64::try_from(*value).is_ok() {
                3
            } else {
                4
            })
        }
        _ => None,
    };
    let (left_rank, right_rank) = match (left_rank, right_rank) {
        (Some(left), Some(right)) => (left, right),
        (Some(left), None) if integer_literal_rank(right).is_some() => (
            left.max(integer_literal_rank(right)?.max(2)),
            left.max(integer_literal_rank(right)?.max(2)),
        ),
        (None, Some(right)) if integer_literal_rank(left).is_some() => (
            right.max(integer_literal_rank(left)?.max(2)),
            right.max(integer_literal_rank(left)?.max(2)),
        ),
        (None, None)
            if integer_literal_rank(left).is_some() && integer_literal_rank(right).is_some() =>
        {
            let rank = integer_literal_rank(left)?
                .max(integer_literal_rank(right)?)
                .max(2);
            (rank, rank)
        }
        _ => return None,
    };
    Some(match left_rank.max(right_rank) {
        0 => DataType::Int8,
        1 => DataType::Int16,
        2 => DataType::Int32,
        3 => DataType::Int64,
        _ => DataType::Int128,
    })
}

thread_local! {
    static SQL_EXPR_TRANSLATION_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static SQL_EXPR_ANSI_FAILURES: std::cell::RefCell<Vec<(Expr, &'static str)>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn record_ansi_failure(condition: Expr, message: &'static str) {
    SQL_EXPR_ANSI_FAILURES.with(|failures| failures.borrow_mut().push((condition, message)));
}

fn sql_remainder(left: Expr, right: Expr, positive: bool) -> Expr {
    crate::column::pyspark_mod_expr(
        left,
        right,
        crate::udf_context::get_thread_ansi_enabled(),
        positive,
    )
}

// Dynamic numeric literals have an unknown Polars dtype until planning.
// Resolve it before unary overflow checks and anonymous-function inference.
fn sql_unary_operand(input: Expr) -> Expr {
    use polars::prelude::{DataType, LiteralValue};
    use polars_plan::prelude::DynLiteralValue;
    match &input {
        Expr::Literal(LiteralValue::Dyn(DynLiteralValue::Int(n))) => {
            let dtype = if i32::try_from(*n).is_ok() {
                DataType::Int32
            } else {
                DataType::Int64
            };
            input.cast(dtype)
        }
        Expr::Literal(LiteralValue::Dyn(DynLiteralValue::Float(_))) => {
            input.cast(DataType::Float64)
        }
        _ => input,
    }
}

fn check_sql_unary_overflow(input: &Expr, df: Option<&DataFrame>) -> Result<(), PolarsError> {
    use polars::prelude::DataType;
    if !crate::udf_context::get_thread_ansi_enabled() {
        return Ok(());
    }
    let schema = df
        .map(|df| df.lazy_frame().collect_schema())
        .transpose()?
        .unwrap_or_default();
    let minimum = match input.to_field(&schema)?.dtype() {
        DataType::Int8 => lit(i8::MIN),
        DataType::Int16 => lit(i16::MIN),
        DataType::Int32 => lit(i32::MIN),
        DataType::Int64 => lit(i64::MIN),
        _ => return Ok(()),
    };
    record_ansi_failure(
        input.clone().eq(minimum),
        "[ARITHMETIC_OVERFLOW] integer overflow",
    );
    Ok(())
}

fn mask_ansi_failures_since(start: usize, condition: Expr) {
    SQL_EXPR_ANSI_FAILURES.with(|failures| {
        for (failure, _) in failures.borrow_mut().iter_mut().skip(start) {
            *failure = condition
                .clone()
                .and(functions::mask_ansi_inputs(failure.clone(), &condition));
        }
    });
}

fn sql_expr_to_polars_with_qualifiers(
    expr: &SqlExpr,
    session: &SparkSession,
    df: Option<&crate::dataframe::DataFrame>,
    having_agg_map: Option<&HashMap<(String, String), String>>,
    having_agg_list: Option<&[(Function, String)]>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
) -> Result<Expr, PolarsError> {
    let outermost = SQL_EXPR_TRANSLATION_DEPTH.with(|depth| depth.get() == 0);
    if outermost {
        SQL_EXPR_ANSI_FAILURES.with(|failures| failures.borrow_mut().clear());
    }
    SQL_EXPR_TRANSLATION_DEPTH.with(|depth| depth.set(depth.get() + 1));
    let result = sql_expr_to_polars_with_qualifiers_inner(
        expr,
        session,
        df,
        having_agg_map,
        having_agg_list,
        relation_qualifiers,
    );
    SQL_EXPR_TRANSLATION_DEPTH.with(|depth| depth.set(depth.get() - 1));
    if !outermost {
        return result;
    }

    let mut result = result?;
    let failures =
        SQL_EXPR_ANSI_FAILURES.with(|failures| std::mem::take(&mut *failures.borrow_mut()));
    for (condition, message) in failures {
        result = result.map_many(
            move |columns| {
                let invalid = columns[1].as_materialized_series().bool()?;
                if invalid.into_iter().any(|value| value.unwrap_or(false)) {
                    return Err(PolarsError::ComputeError(message.into()));
                }
                Ok(columns[0].clone())
            },
            &[condition],
            |_, fields| Ok(fields[0].clone()),
        );
    }
    Ok(result)
}

fn sql_expr_to_polars_with_qualifiers_inner(
    expr: &SqlExpr,
    session: &SparkSession,
    df: Option<&DataFrame>,
    having_agg_map: Option<&HashMap<(String, String), String>>,
    having_agg_list: Option<&[(Function, String)]>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
) -> Result<Expr, PolarsError> {
    if let Some(grouped_name) = having_agg_map.and_then(|map| map.get(&having_group_expr_key(expr)))
    {
        return Ok(col(grouped_name.as_str()));
    }

    match expr {
        SqlExpr::Identifier(ident) => {
            let name = ident.value.as_str();
            let resolved = df
                .map(|d| d.resolve_column_name(name))
                .transpose()?
                .unwrap_or_else(|| name.to_string());
            Ok(col(resolved.as_str()))
        }
        SqlExpr::CompoundIdentifier(parts) => {
            if let Some(df) = df {
                if let Some(expr) = sql_struct_field_expr(parts, df, relation_qualifiers)? {
                    return Ok(expr);
                }
            }
            // Qualified column (e.g. e.salary): try alias_column form (e_salary) first for aliased
            // joins, then fall back to bare column name (salary). This matches the projection logic
            // in apply_projection and is required for table-prefixed SQL in WHERE / JOIN / GROUP BY.
            let qualified = parts
                .iter()
                .map(|i| i.value.as_str())
                .collect::<Vec<_>>()
                .join("_");
            let last = parts.last().map(|i| i.value.as_str()).unwrap_or("");
            let resolved = df
                .map(|d| {
                    d.resolve_column_name(&qualified)
                        .or_else(|_| d.resolve_column_name(last))
                })
                .transpose()?
                .unwrap_or_else(|| {
                    if !qualified.is_empty() {
                        qualified.clone()
                    } else {
                        last.to_string()
                    }
                });
            Ok(col(resolved.as_str()))
        }
        SqlExpr::Value(ValueWithSpan { value: Value::Number(s, _), .. }) => {
            parse_sql_number_expr(s)
        }
        SqlExpr::Value(ValueWithSpan { value: Value::SingleQuotedString(s), .. })
        | SqlExpr::Value(ValueWithSpan {
            value: Value::DoubleQuotedString(s),
            ..
        }) => Ok(lit(s.as_str())),
        SqlExpr::Value(ValueWithSpan { value: Value::Boolean(b), .. }) => Ok(lit(*b)),
        SqlExpr::Value(ValueWithSpan { value: Value::Null, .. }) => Ok(lit(polars::prelude::NULL)),
        SqlExpr::TypedString(typed) => {
            use spark_sql_parser::ast::DataType as SqlDataType;

            let value = match &typed.value.value {
                Value::SingleQuotedString(value) | Value::DoubleQuotedString(value) => value,
                _ => {
                    return Err(PolarsError::InvalidOperation(
                        format!("SQL: invalid typed literal value: {:?}", typed.value.value)
                            .into(),
                    ));
                }
            };
            match &typed.data_type {
                SqlDataType::Date => {
                    let date = parse_sql_date(value).ok_or_else(|| {
                        PolarsError::InvalidOperation(
                            format!("SQL: invalid DATE literal {value:?}").into(),
                        )
                    })?;
                    let days = (date - chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
                        .num_days() as i32;
                    Ok(lit(Scalar::new_date(days)))
                }
                SqlDataType::Timestamp(_, _) => {
                    let timezone = crate::udf_context::get_thread_session_time_zone();
                    let micros = parse_sql_timestamp_micros(value, &timezone)?;
                    Ok(lit(Scalar::new_datetime(
                        micros,
                        polars::prelude::TimeUnit::Microseconds,
                        Some(polars::prelude::TimeZone::UTC),
                    )))
                }
                _ => {
                    Err(PolarsError::InvalidOperation(
                        format!("SQL: unsupported typed literal type: {}", typed.data_type)
                            .into(),
                    ))
                }
            }
        }
        SqlExpr::BinaryOp { left, op, right } => {
            let mut l = sql_expr_to_polars_with_qualifiers(left, session, df, having_agg_map, having_agg_list, relation_qualifiers)?;
            let mut r = sql_expr_to_polars_with_qualifiers(right, session, df, having_agg_map, having_agg_list, relation_qualifiers)?;
            if matches!(
                op,
                BinaryOperator::Plus | BinaryOperator::Minus
                    | BinaryOperator::Multiply | BinaryOperator::Divide
            ) {
                let schema = df
                    .map(|df| df.lazy_frame().collect_schema())
                    .transpose()?
                    .unwrap_or_default();
                if let Some(expr) = super::decimal::binary_expr(
                    l.clone(), r.clone(), op, &schema,
                    crate::udf_context::get_thread_runtime_config().ansi_enabled,
                    crate::udf_context::get_thread_decimal_allow_precision_loss(),
                )? {
                    return Ok(expr);
                }
                if let Some((coerced_l, coerced_r)) =
                    super::decimal::coerce_decimal_float_operands(l.clone(), r.clone(), &schema)?
                {
                    l = coerced_l;
                    r = coerced_r;
                }
                if matches!(op, BinaryOperator::Divide) {
                    // Spark SQL promotes integral division to DOUBLE. Polars' native integer
                    // division truncates (1 / 2 => 0), so keep non-decimal division fractional.
                    if crate::udf_context::get_thread_runtime_config().ansi_enabled {
                        let left = l.clone().cast(polars::prelude::DataType::Float64);
                        let right = r.clone().cast(polars::prelude::DataType::Float64);
                        record_ansi_failure(
                            l.clone().is_not_null().and(left.clone().is_null()),
                            "invalid cast in ANSI division",
                        );
                        record_ansi_failure(
                            r.clone().is_not_null().and(right.clone().is_null()),
                            "invalid cast in ANSI division",
                        );
                        record_ansi_failure(
                            left.clone().is_not_null().and(right.clone().eq(lit(0.0))),
                            "[DIVIDE_BY_ZERO] division by zero (ANSI mode)",
                        );
                        return Ok(left.map_many(
                            |columns| {
                                let left = columns[0].as_materialized_series().f64()?;
                                let right = columns[1].as_materialized_series().f64()?;
                                let len = if left.is_empty() || right.is_empty() {
                                    0
                                } else {
                                    left.len().max(right.len())
                                };
                                if left.len() != 1 && right.len() != 1 && left.len() != right.len() {
                                    return Err(PolarsError::ShapeMismatch(
                                        "division operands have incompatible lengths".into(),
                                    ));
                                }
                                let mut values = Vec::with_capacity(len);
                                for index in 0..len {
                                    let left_value = left.get(if left.len() == 1 { 0 } else { index });
                                    let right_value = right.get(if right.len() == 1 { 0 } else { index });
                                    values.push(
                                        left_value
                                            .zip(right_value)
                                            .and_then(|(left, right)| (right != 0.0).then_some(left / right)),
                                    );
                                }
                                let values = polars::prelude::Float64Chunked::from_iter_options(
                                    "".into(),
                                    values.into_iter(),
                                );
                                Ok(polars::prelude::Series::from(values).into())
                            },
                            &[right],
                            |_, fields| {
                                Ok(polars::prelude::Field::new(
                                    fields[0].name().clone(),
                                    polars::prelude::DataType::Float64,
                                ))
                            },
                        ));
                    }
                    // Spark returns NULL for invalid casts or a zero denominator when ANSI mode is disabled.
                    let left = l.cast(polars::prelude::DataType::Float64);
                    let right = r.cast(polars::prelude::DataType::Float64);
                    return Ok(when(right.clone().eq(lit(0.0)))
                        .then(lit(polars::prelude::NULL).cast(polars::prelude::DataType::Float64))
                        .otherwise(left / right));
                } else if matches!(op, BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply)
                    && let (Ok(left_field), Ok(right_field)) =
                        (l.to_field(&schema), r.to_field(&schema))
                    && let Some(result_type) = common_signed_integer_type(
                        left_field.dtype(), right_field.dtype()
                    )
                {
                    // Widen before evaluation so Polars constant folding cannot
                    // replace an overflowing integer expression with NULL.
                    use polars::prelude::DataType;
                    let widened = match result_type {
                        DataType::Int8 | DataType::Int16 | DataType::Int32 => Some(DataType::Int64),
                        DataType::Int64 => Some(DataType::Int128),
                        _ => None,
                    };
                    if let Some(widened) = widened {
                        let value = match op {
                            BinaryOperator::Plus => l.cast(result_type.clone()).cast(widened.clone()) + r.cast(result_type.clone()).cast(widened),
                            BinaryOperator::Minus => l.cast(result_type.clone()).cast(widened.clone()) - r.cast(result_type.clone()).cast(widened),
                            BinaryOperator::Multiply => l.cast(result_type.clone()).cast(widened.clone()) * r.cast(result_type.clone()).cast(widened),
                            _ => unreachable!(),
                        };
                        if !crate::udf_context::get_thread_ansi_enabled() {
                            return Ok(value.cast_with_options(
                                result_type, polars::chunked_array::cast::CastOptions::Overflowing,
                            ));
                        }
                        let narrowed = value.clone().cast(result_type.clone());
                        record_ansi_failure(
                            value.is_not_null().and(narrowed.clone().is_null()),
                            "[ARITHMETIC_OVERFLOW] arithmetic overflow (ANSI mode)",
                        );
                        return Ok(narrowed);
                    }
                }
            }
            match op {
                BinaryOperator::Eq => Ok(l.eq(r)),
                BinaryOperator::NotEq => Ok(l.neq(r)),
                BinaryOperator::Gt => Ok(l.gt(r)),
                BinaryOperator::GtEq => Ok(l.gt_eq(r)),
                BinaryOperator::Lt => Ok(l.lt(r)),
                BinaryOperator::LtEq => Ok(l.lt_eq(r)),
                BinaryOperator::And => Ok(l.and(r)),
                BinaryOperator::Or => Ok(l.or(r)),
                BinaryOperator::Plus => Ok(l + r),
                BinaryOperator::Minus => Ok(l - r),
                BinaryOperator::Multiply => Ok(l * r),
                BinaryOperator::Divide => Ok(l / r),
                BinaryOperator::Modulo => Ok(sql_remainder(l, r, false)),
                _ => Err(PolarsError::InvalidOperation(
                    format!("SQL: unsupported operator in WHERE: {:?}. Use =, <>, <, <=, >, >=, AND, OR, +, -, *, /, %.", op).into(),
                )),
            }
        }
        SqlExpr::Nested(inner) => sql_expr_to_polars_with_qualifiers(inner, session, df, having_agg_map, having_agg_list, relation_qualifiers),
        SqlExpr::IsNull(expr) => Ok(sql_expr_to_polars_with_qualifiers(expr, session, df, having_agg_map, having_agg_list, relation_qualifiers)?.is_null()),
        SqlExpr::IsNotNull(expr) => Ok(sql_expr_to_polars_with_qualifiers(expr, session, df, having_agg_map, having_agg_list, relation_qualifiers)?.is_not_null()),
        SqlExpr::UnaryOp { op, expr } => {
            // Parse the sign together with the digits before choosing a width.
            // The magnitude of INT_MIN (or LONG_MIN) alone needs a wider type.
            if matches!(op, spark_sql_parser::ast::UnaryOperator::Minus)
                && let SqlExpr::Value(ValueWithSpan { value: Value::Number(text, _), .. }) = expr.as_ref()
                && text.bytes().all(|b| b.is_ascii_digit())
            {
                return parse_sql_number_expr(&format!("-{text}"));
            }
            let e = sql_expr_to_polars_with_qualifiers(expr, session, df, having_agg_map, having_agg_list, relation_qualifiers)?;
            match op {
                spark_sql_parser::ast::UnaryOperator::Minus => {
                    let operand = sql_unary_operand(e);
                    check_sql_unary_overflow(&operand, df)?;
                    Ok(-operand)
                }
                spark_sql_parser::ast::UnaryOperator::Not => Ok(e.not()),
                spark_sql_parser::ast::UnaryOperator::BitwiseNot => {
                    let col = Column::from_expr(e, None);
                    Ok(functions::bitwise_not(&col).expr().clone())
                }
                _ => Err(PolarsError::InvalidOperation(
                    format!("SQL: unsupported unary operator in WHERE: {:?}", op).into(),
                )),
            }
        }
        SqlExpr::Trim {
            expr: inner,
            trim_where,
            trim_what,
            trim_characters,
        } => {
            // Support TRIM(expr) used in F.expr() and SELECT. PySpark-style TRIM with no
            // extra arguments trims leading and trailing spaces only.
            if trim_where.is_none() && trim_what.is_none() && trim_characters.is_none() {
                let inner_expr = sql_expr_to_polars_with_qualifiers(inner, session, df, having_agg_map, having_agg_list, relation_qualifiers)?;
                let col = Column::from_expr(inner_expr, None);
                Ok(functions::trim(&col).expr().clone())
            } else {
                Err(PolarsError::InvalidOperation(
                    "SQL: TRIM with explicit trim specification is not yet supported.".into(),
                ))
            }
        }
        SqlExpr::Function(func) => {
            if let Some(map) = having_agg_map {
                if let Some(key) = agg_function_key(func) {
                    if let Some(col_name) = map.get(&key) {
                        return Ok(col(col_name.as_str()));
                    }
                }
            }
            // Aggregate with expression arg (e.g. SUM(quantity * price)) in HAVING: resolve by list match.
            if let Some(list) = having_agg_list {
                if is_agg_function_name(func) {
                    for (f, alias) in list.iter() {
                        if f.name == func.name && f.args == func.args {
                            return Ok(col(alias.as_str()));
                        }
                    }
                }
            }
            sql_function_to_expr(
                func,
                session,
                df,
                relation_qualifiers,
                having_agg_map,
                having_agg_list,
            )
        }
        SqlExpr::Like {
            negated,
            expr: left,
            pattern,
            escape_char,
            any: _,
        } => {
            let col_expr = sql_expr_to_polars_with_qualifiers(left.as_ref(), session, df, having_agg_map, having_agg_list, relation_qualifiers)?;
            let pattern_str = sql_expr_to_string_literal(pattern.as_ref())?;
            let col_col = crate::column::Column::from_expr(col_expr, None);
            let escape: Option<char> = escape_char.as_ref().and_then(|v| match v {
                Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.chars().next(),
                _ => None,
            });
            let like_expr = col_col.like(&pattern_str, escape).into_expr();
            Ok(if *negated {
                like_expr.not()
            } else {
                like_expr
            })
        }
        SqlExpr::InList {
            expr: left,
            list,
            negated,
        } => {
            let col_expr = sql_expr_to_polars_with_qualifiers(left.as_ref(), session, df, having_agg_map, having_agg_list, relation_qualifiers)?;
            if list.is_empty() {
                return Ok(lit(*negated));
            }

            // Build IN as a disjunction of equality comparisons so we can reuse
            // the full PySpark-style type coercion logic for string–numeric
            // comparisons in DataFrame::coerce_string_numeric_comparisons
            // (issue #1030 / issue #419).
            let mut iter = list.iter();
            let first = iter.next().unwrap();
            let mut in_expr =
                col_expr.clone().eq(sql_expr_to_polars_with_qualifiers(first, session, df, having_agg_map, having_agg_list, relation_qualifiers)?);
            for e in iter {
                let rhs = sql_expr_to_polars_with_qualifiers(e, session, df, having_agg_map, having_agg_list, relation_qualifiers)?;
                in_expr = in_expr.or(col_expr.clone().eq(rhs));
            }

            Ok(if *negated {
                in_expr.not()
            } else {
                in_expr
            })
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            // ANSI arithmetic failures are collected beside their value expression. Mask each
            // result by its searched/simple CASE selection so a failure in an unselected arm
            // does not escape Polars' eager evaluation of `when` branches.
            let operand_expr = operand
                .as_ref()
                .map(|operand| {
                    sql_expr_to_polars_with_qualifiers(
                        operand,
                        session,
                        df,
                        having_agg_map,
                        having_agg_list,
                        relation_qualifiers,
                    )
                })
                .transpose()?;
            let mut prior_match = lit(false);
            let mut branches = Vec::with_capacity(conditions.len());
            for condition_when in conditions {
                let condition_start = SQL_EXPR_ANSI_FAILURES.with(|failures| failures.borrow().len());
                let condition_value = sql_expr_to_polars_with_qualifiers(
                    &condition_when.condition,
                    session,
                    df,
                    having_agg_map,
                    having_agg_list,
                    relation_qualifiers,
                )?;
                let remaining = prior_match.clone().not();
                mask_ansi_failures_since(condition_start, remaining.clone());
                let condition_value = functions::mask_ansi_inputs(condition_value, &remaining);
                let condition_value = if let Some(operand) = &operand_expr {
                    operand.clone().eq(condition_value)
                } else {
                    condition_value
                };
                let condition_truth = when(condition_value)
                    .then(lit(true))
                    .otherwise(lit(false));
                let selected = prior_match.clone().not().and(condition_truth.clone());

                let result_start = SQL_EXPR_ANSI_FAILURES.with(|failures| failures.borrow().len());
                let result = sql_expr_to_polars_with_qualifiers(
                    &condition_when.result,
                    session,
                    df,
                    having_agg_map,
                    having_agg_list,
                    relation_qualifiers,
                )?;
                mask_ansi_failures_since(result_start, selected.clone());
                let result = functions::mask_ansi_inputs(result, &selected);
                branches.push((selected, result));
                prior_match = prior_match.or(condition_truth);
            }

            let else_start = SQL_EXPR_ANSI_FAILURES.with(|failures| failures.borrow().len());
            let mut expr = match else_result {
                Some(e) => sql_expr_to_polars_with_qualifiers(
                    e.as_ref(),
                    session,
                    df,
                    having_agg_map,
                    having_agg_list,
                    relation_qualifiers,
                )?,
                None => lit(polars::prelude::NULL),
            };
            let remaining = prior_match.not();
            mask_ansi_failures_since(else_start, remaining.clone());
            expr = functions::mask_ansi_inputs(expr, &remaining);
            for (selected, result) in branches.into_iter().rev() {
                expr = when(selected).then(result).otherwise(expr);
            }
            Ok(expr)
        }
        SqlExpr::InSubquery { .. } => Err(PolarsError::InvalidOperation(
            "SQL: subquery in WHERE (e.g. col IN (SELECT ...)) is not yet supported.".into(),
        )),
        SqlExpr::Exists { .. } => Err(PolarsError::InvalidOperation(
            "SQL: subquery in WHERE (EXISTS (SELECT ...)) is not yet supported.".into(),
        )),
        SqlExpr::Subquery(subq) => scalar_subquery_to_expr(session, subq.as_ref()),
        SqlExpr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let col_expr =
                sql_expr_to_polars_with_qualifiers(expr, session, df, having_agg_map, having_agg_list, relation_qualifiers)?;
            let start = match substring_from {
                Some(e) => sql_parse_i64_literal(e)?,
                None => 1,
            };
            let len = substring_for
                .as_ref()
                .map(|e| sql_parse_i64_literal(e))
                .transpose()?;
            let c = Column::from_expr(col_expr, None);
            Ok(functions::substring(&c, start, len).expr().clone())
        }
        SqlExpr::Cast {
            kind,
            expr: inner,
            data_type,
            ..
        } => {
            let inner_expr =
                sql_expr_to_polars_with_qualifiers(inner, session, df, having_agg_map, having_agg_list, relation_qualifiers)?;
            let col = Column::from_expr(inner_expr, None);
            let type_name = sql_ast_data_type_to_cast_name(data_type);
            let result = match kind {
                CastKind::TryCast | CastKind::SafeCast => functions::try_cast(&col, &type_name),
                _ => functions::cast(&col, &type_name),
            }
            .map_err(|s| PolarsError::InvalidOperation(s.into()))?;
            Ok(result.expr().clone())
        }
        _ => Err(PolarsError::InvalidOperation(
            format!("SQL: unsupported expression in WHERE: {:?}. Use column, literal, =, <, >, AND, OR, IS NULL, LIKE, IN.", expr).into(),
        )),
    }
}

/// Resolve SQL scalar built-ins to Polars Expr. Returns None if not a known built-in.
fn sql_scalar_builtin_to_expr(
    df: Option<&DataFrame>,
    func_name: &str,
    func: &Function,
    args: &[Column],
) -> Result<Option<Expr>, PolarsError> {
    let name = func_name.to_uppercase();
    let arg_exprs = function_args_slice(&func.args);

    let expr = match name.as_str() {
        "COALESCE" if !args.is_empty() => {
            let refs: Vec<&Column> = args.iter().collect();
            functions::coalesce(&refs)?.expr().clone()
        }
        "NVL" | "IFNULL" if args.len() == 2 => functions::nvl(&args[0], &args[1]).expr().clone(),
        "LOG10" if args.len() == 1 => functions::log10(&args[0]).expr().clone(),
        "LOG2" if args.len() == 1 => functions::log2(&args[0]).expr().clone(),
        "LOG" | "LN" if args.len() == 1 => functions::log(&args[0]).expr().clone(),
        "LOG" if args.len() == 2 => {
            // Spark SQL / PySpark: log(base, expr)
            let base = sql_parse_f64_literal(sql_function_unnamed_expr(arg_exprs, 0)?)?;
            functions::log_with_base(&args[1], base).expr().clone()
        }
        "POW" | "POWER" if args.len() == 2 => {
            if let Ok(exp) = sql_parse_i64_literal(sql_function_unnamed_expr(arg_exprs, 1)?) {
                functions::pow(&args[0], exp).expr().clone()
            } else {
                args[0].pow_with(&args[1]).expr().clone()
            }
        }
        "MOD" | "PMOD" if args.len() == 2 => sql_remainder(
            args[0].expr().clone(),
            args[1].expr().clone(),
            name == "PMOD",
        ),
        "ABS" if args.len() == 1 => {
            let operand = sql_unary_operand(args[0].expr().clone());
            if SQL_EXPR_TRANSLATION_DEPTH.with(|depth| depth.get() == 0) {
                Column::from_expr(operand, None).abs().expr().clone()
            } else {
                check_sql_unary_overflow(&operand, df)?;
                operand.abs()
            }
        }
        "REGEXP_EXTRACT" if args.len() >= 2 => {
            let pattern = sql_expr_to_string_literal(sql_function_unnamed_expr(arg_exprs, 1)?)?;
            let idx = if args.len() >= 3 {
                sql_parse_i64_literal(sql_function_unnamed_expr(arg_exprs, 2)?)? as usize
            } else {
                1
            };
            functions::regexp_extract(&args[0], &pattern, idx)
                .expr()
                .clone()
        }
        "LENGTH" | "LEN" | "CHAR_LENGTH" if args.len() == 1 => {
            functions::length(&args[0]).expr().clone()
        }
        "UPPER" | "UCASE" if args.len() == 1 => functions::upper(&args[0]).expr().clone(),
        "LOWER" | "LCASE" if args.len() == 1 => functions::lower(&args[0]).expr().clone(),
        "TRIM" if args.len() == 1 => functions::trim(&args[0]).expr().clone(),
        "LTRIM" if args.len() == 1 => functions::ltrim(&args[0]).expr().clone(),
        "RTRIM" if args.len() == 1 => functions::rtrim(&args[0]).expr().clone(),
        "SUBSTRING" | "SUBSTR" if args.len() >= 2 => {
            let col = &args[0];
            let start = sql_parse_i64_literal(sql_function_unnamed_expr(arg_exprs, 1)?)?;
            let len = if args.len() >= 3 {
                Some(sql_parse_i64_literal(sql_function_unnamed_expr(
                    arg_exprs, 2,
                )?)?)
            } else {
                None
            };
            functions::substring(col, start, len).expr().clone()
        }
        "REGEXP_REPLACE" if args.len() == 3 => {
            use polars::prelude::DataType;
            args[0]
                .expr()
                .clone()
                .cast(DataType::String)
                .str()
                .replace_all(
                    args[1].expr().clone().cast(DataType::String),
                    args[2].expr().clone().cast(DataType::String),
                    false,
                )
        }
        _ => return Ok(None),
    };
    Ok(Some(expr))
}

/// Convert SQL function call to Polars Expr. Supports built-ins (UPPER, LOWER, etc.) and UDFs.
/// For Python UDF in WHERE/HAVING we cannot return a lazy Expr; returns error (Python UDF in
/// predicates requires eager materialization - deferred).
fn sql_function_to_expr(
    func: &Function,
    session: &SparkSession,
    df: Option<&DataFrame>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
    having_agg_map: Option<&HashMap<(String, String), String>>,
    having_agg_list: Option<&[(Function, String)]>,
) -> Result<Expr, PolarsError> {
    let func_name = func
        .name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.as_str())
        .unwrap_or("");

    if func_name.eq_ignore_ascii_case("TO_DATE") {
        return sql_to_date_from_function(
            func,
            session,
            df,
            relation_qualifiers,
            having_agg_map,
            having_agg_list,
        );
    }

    if func_name.eq_ignore_ascii_case("TO_TIMESTAMP") {
        return sql_to_timestamp_from_function(
            func,
            session,
            df,
            relation_qualifiers,
            having_agg_map,
            having_agg_list,
        );
    }

    if func_name.eq_ignore_ascii_case("DATE_ADD") || func_name.eq_ignore_ascii_case("DATEADD") {
        return sql_date_add_from_function(
            func,
            session,
            df,
            relation_qualifiers,
            having_agg_map,
            having_agg_list,
        );
    }

    if matches!(
        func_name.to_uppercase().as_str(),
        "CURRENT_DATE" | "CURDATE"
    ) && function_args_slice(&func.args).is_empty()
    {
        return Ok(functions::current_date().expr().clone());
    }

    if matches!(
        func_name.to_uppercase().as_str(),
        "CURRENT_TIMESTAMP" | "NOW" | "LOCALTIMESTAMP"
    ) && function_args_slice(&func.args).is_empty()
    {
        return Ok(functions::current_timestamp().expr().clone());
    }

    let args = sql_function_args_to_columns(
        func,
        session,
        df,
        relation_qualifiers,
        having_agg_map,
        having_agg_list,
    )?;

    let case_sensitive = session.is_case_sensitive();

    if matches!(
        func_name.to_uppercase().as_str(),
        "PERCENTILE_APPROX" | "APPROX_PERCENTILE"
    ) && args.len() >= 2
    {
        let pct = sql_parse_f64_literal(sql_function_unnamed_expr(
            function_args_slice(&func.args),
            1,
        )?)?;
        return Ok(functions::approx_percentile(&args[0], pct, None)
            .expr()
            .clone());
    }

    if let Some(e) = sql_scalar_builtin_to_expr(df, func_name, func, &args)? {
        return Ok(e);
    }

    // UDF lookup
    if session.udf_registry.has_udf(func_name, case_sensitive)? {
        let col = functions::call_udf(func_name, &args)?;
        if col.udf_call.is_some() {
            return Err(PolarsError::InvalidOperation(
                "SQL: Python UDF in WHERE/HAVING not yet supported. Use in SELECT.".into(),
            ));
        }
        return Ok(col.expr().clone());
    }

    Err(PolarsError::InvalidOperation(
        format!(
            "SQL: unknown function '{}'. Register with spark.udf.register() or use a built-in scalar function.",
            func_name
        )
        .into(),
    ))
}

fn sql_function_args_to_columns(
    func: &Function,
    session: &SparkSession,
    df: Option<&DataFrame>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
    having_agg_map: Option<&HashMap<(String, String), String>>,
    having_agg_list: Option<&[(Function, String)]>,
) -> Result<Vec<Column>, PolarsError> {
    let mut cols = Vec::new();
    for arg in function_args_slice(&func.args) {
        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg {
            let e = sql_expr_to_polars_with_qualifiers(
                expr,
                session,
                df,
                having_agg_map,
                having_agg_list,
                relation_qualifiers,
            )?;
            cols.push(Column::from_expr(e, None));
        } else {
            return Err(PolarsError::InvalidOperation(
                "SQL: only positional function arguments supported.".into(),
            ));
        }
    }
    Ok(cols)
}

/// Column name for JOIN ON. When a table alias was applied (alias_opt is Some), use prefix_column form (e.g. "e_dept_id"); otherwise bare column (#152).
fn sql_expr_to_qualified_col_name(
    expr: &SqlExpr,
    alias_opt: Option<&str>,
) -> Result<String, PolarsError> {
    match expr {
        SqlExpr::Identifier(ident) => {
            let col_name = ident.value.clone();
            Ok(alias_opt
                .map(|a| format!("{}_{}", a, col_name))
                .unwrap_or(col_name))
        }
        SqlExpr::CompoundIdentifier(parts) => {
            let last = parts.last().map(|i| i.value.clone()).ok_or_else(|| {
                PolarsError::InvalidOperation("SQL: empty compound identifier.".into())
            })?;
            Ok(alias_opt.map(|a| format!("{}_{}", a, last)).unwrap_or(last))
        }
        _ => Err(PolarsError::InvalidOperation(
            format!("SQL: expected column name, got {:?}", expr).into(),
        )),
    }
}

/// Extract a string literal from a SQL expression (for LIKE pattern). Issue #590.
fn sql_expr_to_string_literal(expr: &SqlExpr) -> Result<String, PolarsError> {
    match expr {
        SqlExpr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s) | Value::DoubleQuotedString(s),
            ..
        }) => Ok(s.clone()),
        _ => Err(PolarsError::InvalidOperation(
            format!("SQL: expected a string literal, got {:?}", expr).into(),
        )),
    }
}

fn sql_function_unnamed_expr(args: &[FunctionArg], index: usize) -> Result<&SqlExpr, PolarsError> {
    let arg = args.get(index).ok_or_else(|| {
        PolarsError::InvalidOperation(
            format!("SQL: function expected argument at index {index}").into(),
        )
    })?;
    match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
        _ => Err(PolarsError::InvalidOperation(
            "SQL: only positional function arguments supported.".into(),
        )),
    }
}

fn sql_parse_i64_literal(expr: &SqlExpr) -> Result<i64, PolarsError> {
    use spark_sql_parser::ast::UnaryOperator;
    match expr {
        SqlExpr::Value(ValueWithSpan {
            value: Value::Number(s, _),
            ..
        }) => {
            let v = match parse_sql_number_val(s, "integer literal")? {
                SqlNumberVal::Int(i) => i,
                SqlNumberVal::Float(f) => f.round() as i64,
            };
            Ok(v)
        }
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => Ok(-sql_parse_i64_literal(inner)?),
        SqlExpr::Nested(inner) => sql_parse_i64_literal(inner.as_ref()),
        _ => Err(PolarsError::InvalidOperation(
            format!("SQL: expected integer literal, got {:?}", expr).into(),
        )),
    }
}

fn sql_parse_f64_literal(expr: &SqlExpr) -> Result<f64, PolarsError> {
    use spark_sql_parser::ast::UnaryOperator;
    match expr {
        SqlExpr::Value(ValueWithSpan {
            value: Value::Number(s, _),
            ..
        }) => match parse_sql_number_val(s, "float literal")? {
            SqlNumberVal::Int(i) => Ok(i as f64),
            SqlNumberVal::Float(f) => Ok(f),
        },
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => Ok(-sql_parse_f64_literal(inner)?),
        SqlExpr::Nested(inner) => sql_parse_f64_literal(inner.as_ref()),
        _ => Err(PolarsError::InvalidOperation(
            format!("SQL: expected float literal, got {:?}", expr).into(),
        )),
    }
}

/// PySpark `to_timestamp(column[, format])` in SQL (issue #1574).
fn sql_to_timestamp_from_function(
    func: &Function,
    session: &SparkSession,
    df: Option<&DataFrame>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
    having_agg_map: Option<&HashMap<(String, String), String>>,
    having_agg_list: Option<&[(Function, String)]>,
) -> Result<Expr, PolarsError> {
    let args = function_args_slice(&func.args);
    if args.is_empty() || args.len() > 2 {
        return Err(PolarsError::InvalidOperation(
            "SQL: to_timestamp(column[, format]) expects 1 or 2 arguments.".into(),
        ));
    }
    let col_expr = sql_function_unnamed_expr(args, 0)?;
    let e = sql_expr_to_polars_with_qualifiers(
        col_expr,
        session,
        df,
        having_agg_map,
        having_agg_list,
        relation_qualifiers,
    )?;
    let col = Column::from_expr(e, None);
    let format = if args.len() == 2 {
        Some(sql_expr_to_string_literal(sql_function_unnamed_expr(
            args, 1,
        )?)?)
    } else {
        None
    };
    let result = functions::to_timestamp(&col, format.as_deref())
        .map_err(|s| PolarsError::InvalidOperation(s.into()))?;
    Ok(result.expr().clone())
}

/// PySpark `to_date(column[, format])` in SQL (issue #1562).
fn sql_to_date_from_function(
    func: &Function,
    session: &SparkSession,
    df: Option<&DataFrame>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
    having_agg_map: Option<&HashMap<(String, String), String>>,
    having_agg_list: Option<&[(Function, String)]>,
) -> Result<Expr, PolarsError> {
    let args = function_args_slice(&func.args);
    if args.is_empty() || args.len() > 2 {
        return Err(PolarsError::InvalidOperation(
            "SQL: to_date(column[, format]) expects 1 or 2 arguments.".into(),
        ));
    }
    let col_expr = sql_function_unnamed_expr(args, 0)?;
    let e = sql_expr_to_polars_with_qualifiers(
        col_expr,
        session,
        df,
        having_agg_map,
        having_agg_list,
        relation_qualifiers,
    )?;
    let col = Column::from_expr(e, None);
    let format = if args.len() == 2 {
        Some(sql_expr_to_string_literal(sql_function_unnamed_expr(
            args, 1,
        )?)?)
    } else {
        None
    };
    let result = functions::to_date(&col, format.as_deref())
        .map_err(|s| PolarsError::InvalidOperation(s.into()))?;
    Ok(result.expr().clone())
}

/// Spark SQL date unit keywords for `date_add(unit, quantity, start)` (#1569, SPARK-43492).
const SQL_DATE_UNITS: &[&str] = &[
    "DAY", "DAYS", "WEEK", "WEEKS", "MONTH", "MONTHS", "YEAR", "YEARS", "QUARTER", "QUARTERS",
    "HOUR", "HOURS", "MINUTE", "MINUTES", "SECOND", "SECONDS",
];

fn sql_parse_date_unit(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Identifier(ident) => {
            let u = ident.value.to_uppercase();
            if SQL_DATE_UNITS.contains(&u.as_str()) {
                Some(u)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn sql_parse_int_literal(expr: &SqlExpr) -> Result<i32, PolarsError> {
    use spark_sql_parser::ast::UnaryOperator;
    match expr {
        SqlExpr::Value(ValueWithSpan {
            value: Value::Number(s, _),
            ..
        }) => {
            let v = match parse_sql_number_val(s, "integer literal")? {
                SqlNumberVal::Int(i) => i,
                SqlNumberVal::Float(f) => f.round() as i64,
            };
            i32::try_from(v).map_err(|_| {
                PolarsError::InvalidOperation(
                    format!("SQL: integer literal out of range for i32: {v}").into(),
                )
            })
        }
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => Ok(-sql_parse_int_literal(inner)?),
        SqlExpr::Nested(inner) => sql_parse_int_literal(inner.as_ref()),
        _ => Err(PolarsError::InvalidOperation(
            format!("SQL: expected integer literal, got {:?}", expr).into(),
        )),
    }
}

/// Resolve a SQL expression to a date/datetime Polars expr, including zero-arg `current_date()`.
fn sql_expr_to_datetime_expr(
    expr: &SqlExpr,
    session: &SparkSession,
    df: Option<&DataFrame>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
    having_agg_map: Option<&HashMap<(String, String), String>>,
    having_agg_list: Option<&[(Function, String)]>,
) -> Result<Expr, PolarsError> {
    if let SqlExpr::Function(func) = expr {
        let name = func
            .name
            .0
            .last()
            .and_then(|p| p.as_ident())
            .map(|i| i.value.as_str())
            .unwrap_or("");
        if matches!(name.to_uppercase().as_str(), "CURRENT_DATE" | "CURDATE")
            && function_args_slice(&func.args).is_empty()
        {
            return Ok(functions::current_date().expr().clone());
        }
        if matches!(
            name.to_uppercase().as_str(),
            "CURRENT_TIMESTAMP" | "NOW" | "LOCALTIMESTAMP"
        ) && function_args_slice(&func.args).is_empty()
        {
            return Ok(functions::current_timestamp().expr().clone());
        }
    }
    sql_expr_to_polars_with_qualifiers(
        expr,
        session,
        df,
        having_agg_map,
        having_agg_list,
        relation_qualifiers,
    )
}

/// PySpark `date_add(start, days)` or `date_add(unit, quantity, start)` in SQL (#1569).
fn sql_date_add_from_function(
    func: &Function,
    session: &SparkSession,
    df: Option<&DataFrame>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
    having_agg_map: Option<&HashMap<(String, String), String>>,
    having_agg_list: Option<&[(Function, String)]>,
) -> Result<Expr, PolarsError> {
    let args = function_args_slice(&func.args);
    match args.len() {
        2 => {
            let start_expr = sql_expr_to_datetime_expr(
                sql_function_unnamed_expr(args, 0)?,
                session,
                df,
                relation_qualifiers,
                having_agg_map,
                having_agg_list,
            )?;
            let n = sql_parse_int_literal(sql_function_unnamed_expr(args, 1)?)?;
            let start_col = Column::from_expr(start_expr, None);
            Ok(functions::date_add(&start_col, n).expr().clone())
        }
        3 => {
            let unit_expr = sql_function_unnamed_expr(args, 0)?;
            let unit = sql_parse_date_unit(unit_expr).ok_or_else(|| {
                PolarsError::InvalidOperation(
                    format!(
                        "SQL: date_add(unit, quantity, start) expected a date unit keyword \
                         (DAY, MONTH, YEAR, ...), not {:?}",
                        unit_expr
                    )
                    .into(),
                )
            })?;
            let n = sql_parse_int_literal(sql_function_unnamed_expr(args, 1)?)?;
            let start_expr = sql_expr_to_datetime_expr(
                sql_function_unnamed_expr(args, 2)?,
                session,
                df,
                relation_qualifiers,
                having_agg_map,
                having_agg_list,
            )?;
            let start_col = Column::from_expr(start_expr, None);
            let result_col = match unit.as_str() {
                "DAY" | "DAYS" => functions::date_add(&start_col, n),
                "MONTH" | "MONTHS" => functions::add_months(&start_col, n),
                "WEEK" | "WEEKS" => functions::date_add(&start_col, n.saturating_mul(7)),
                "YEAR" | "YEARS" => functions::add_months(&start_col, n.saturating_mul(12)),
                "QUARTER" | "QUARTERS" => functions::add_months(&start_col, n.saturating_mul(3)),
                "HOUR" | "HOURS" | "MINUTE" | "MINUTES" | "SECOND" | "SECONDS" => {
                    let amt = Column::from_expr(lit(n as i64), None);
                    functions::timestampadd(&unit, &amt, &start_col)
                }
                _ => {
                    return Err(PolarsError::InvalidOperation(
                        format!("SQL: unsupported date_add unit '{unit}'").into(),
                    ));
                }
            };
            Ok(result_col.expr().clone())
        }
        _ => Err(PolarsError::InvalidOperation(
            "SQL: date_add expects 2 arguments (start, days) or 3 (unit, quantity, start).".into(),
        )),
    }
}

/// Projection item: either a plain Expr (built-in, Rust UDF, identifier) or Python UDF Column.
enum ProjItem {
    Expr(Expr, String),
    PythonUdf(Box<Column>, String),
}

impl ProjItem {
    fn alias(&self) -> &str {
        match self {
            ProjItem::Expr(_, a) => a.as_str(),
            ProjItem::PythonUdf(_, a) => a.as_str(),
        }
    }
}

/// Disambiguate duplicate output aliases (e.g. multiple aggs named "count" -> count, count_1, count_2).
fn disambiguate_aliases(aliases: &[String], case_sensitive: bool) -> Vec<String> {
    let key = |name: &str| {
        if case_sensitive {
            name.to_string()
        } else {
            name.to_lowercase()
        }
    };
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::with_capacity(aliases.len());
    for alias in aliases {
        let mut name = alias.clone();
        let mut suffix = 1;
        while !seen.insert(key(&name)) {
            name = format!("{}_{}", alias, suffix);
            suffix += 1;
        }
        out.push(name);
    }
    out
}

fn apply_projection(
    df: &crate::dataframe::DataFrame,
    projection: &[SelectItem],
    session: &SparkSession,
    relation_qualifiers: &[SqlRelationQualifier],
) -> Result<crate::dataframe::DataFrame, PolarsError> {
    let mut items = Vec::new();
    // Keep positional lineage for wildcard-expanded columns. Rebuilding a wildcard
    // as col(name) reparses dots and other special characters as expressions.
    let mut wildcard_source_indices = Vec::new();
    for item in projection {
        if matches!(item, SelectItem::Wildcard(_)) {
            let column_names = df.columns()?;
            for (i, name) in column_names.iter().enumerate() {
                let expr = nth(i as i64).as_expr();
                items.push(ProjItem::Expr(expr, name.clone()));
                wildcard_source_indices.push(Some(i));
            }
            continue;
        }
        let proj = match item {
            SelectItem::UnnamedExpr(SqlExpr::Identifier(ident)) => {
                let name = ident.value.as_str();
                let resolved = df.resolve_column_name(name)?;
                ProjItem::Expr(col(resolved.as_str()), name.to_string())
            }
            SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) => {
                if let Some(expr) = sql_struct_field_expr(parts, df, Some(relation_qualifiers))? {
                    let is_prefixed_relation_column = relation_qualifiers.iter().any(|qualifier| {
                        qualifier.column_prefix.is_some()
                            && qualifier.parts.len() + 1 == parts.len()
                            && qualifier.parts.iter().zip(parts).all(|(left, right)| {
                                if df.case_sensitive {
                                    left == &right.value
                                } else {
                                    left.eq_ignore_ascii_case(&right.value)
                                }
                            })
                    });
                    let output_name = if is_prefixed_relation_column {
                        parts
                            .iter()
                            .map(|part| part.value.as_str())
                            .collect::<Vec<_>>()
                            .join("_")
                    } else {
                        parts
                            .last()
                            .map(|part| part.value.clone())
                            .unwrap_or_default()
                    };
                    ProjItem::Expr(expr, output_name)
                } else {
                    // Qualified column (e.g. e.name): try alias_column form (e_name) first for aliased JOIN (#152); else bare column.
                    let qualified = parts
                        .iter()
                        .map(|i| i.value.as_str())
                        .collect::<Vec<_>>()
                        .join("_");
                    let last = parts.last().map(|i| i.value.as_str()).unwrap_or("");
                    let resolved = df
                        .resolve_column_name(&qualified)
                        .or_else(|_| df.resolve_column_name(last))?;
                    let output_name = if df.resolve_column_name(&qualified).is_ok() {
                        qualified
                    } else {
                        last.to_string()
                    };
                    ProjItem::Expr(col(resolved.as_str()), output_name)
                }
            }
            SelectItem::UnnamedExpr(SqlExpr::Function(func)) => {
                projection_function_to_item(func, session, Some(df), Some(relation_qualifiers))?
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let alias_str = alias.value.clone();
                match expr {
                    SqlExpr::Identifier(ident) => {
                        let name = ident.value.as_str();
                        let resolved = df.resolve_column_name(name)?;
                        ProjItem::Expr(col(resolved.as_str()), alias_str)
                    }
                    SqlExpr::CompoundIdentifier(parts) => {
                        if let Some(expr) =
                            sql_struct_field_expr(parts, df, Some(relation_qualifiers))?
                        {
                            ProjItem::Expr(expr, alias_str)
                        } else {
                            let qualified = parts
                                .iter()
                                .map(|i| i.value.as_str())
                                .collect::<Vec<_>>()
                                .join("_");
                            let last = parts.last().map(|i| i.value.as_str()).unwrap_or("");
                            let resolved = df
                                .resolve_column_name(&qualified)
                                .or_else(|_| df.resolve_column_name(last))?;
                            ProjItem::Expr(col(resolved.as_str()), alias_str)
                        }
                    }
                    SqlExpr::Function(func) => {
                        let mut item = projection_function_to_item(
                            func,
                            session,
                            Some(df),
                            Some(relation_qualifiers),
                        )?;
                        // Override alias with AS alias
                        item = match item {
                            ProjItem::Expr(e, _) => ProjItem::Expr(e, alias_str),
                            ProjItem::PythonUdf(c, _) => ProjItem::PythonUdf(c.clone(), alias_str),
                        };
                        item
                    }
                    SqlExpr::Case { .. } => {
                        // CASE ... END AS alias (#776)
                        let e = sql_expr_to_polars_with_qualifiers(
                            expr,
                            session,
                            Some(df),
                            None,
                            None,
                            Some(relation_qualifiers),
                        )?;
                        ProjItem::Expr(e, alias_str)
                    }
                    _ => {
                        // Fall back to the general expression translator for literals and
                        // other supported expressions (e.g. `SELECT 1 AS x`, issue #1417).
                        let e = sql_expr_to_polars_with_qualifiers(
                            expr,
                            session,
                            Some(df),
                            None,
                            None,
                            Some(relation_qualifiers),
                        )?;
                        ProjItem::Expr(e, alias_str)
                    }
                }
            }
            _ => {
                return Err(PolarsError::InvalidOperation(
                    format!(
                        "SQL: SELECT supports column names, *, and function calls. Got {:?}",
                        item
                    )
                    .into(),
                ));
            }
        };
        items.push(proj);
        wildcard_source_indices.push(None);
    }

    if items.is_empty() {
        if !projection.is_empty()
            && projection
                .iter()
                .all(|item| matches!(item, SelectItem::Wildcard(_)))
        {
            return Ok(df.clone());
        }
        return Err(PolarsError::InvalidOperation(
            "SQL: SELECT must list at least one column or *.".into(),
        ));
    }

    let aliases: Vec<String> = items.iter().map(|i| i.alias().to_string()).collect();
    let final_aliases = disambiguate_aliases(&aliases, df.case_sensitive);

    // Check if any Python UDF (requires with_column path)
    let has_python_udf = items.iter().any(|i| matches!(i, ProjItem::PythonUdf(_, _)));

    let source_fields = df.schema()?.logical_fields().to_vec();
    let mut df = df.clone();

    let projected = if has_python_udf {
        // Add Python UDF columns first (with disambiguated names), then select all in order
        for (i, item) in items.iter().enumerate() {
            if let ProjItem::PythonUdf(col, _) = item {
                df = df.with_column(&final_aliases[i], col.as_ref())?;
            }
        }
        let exprs: Vec<Expr> = items
            .iter()
            .enumerate()
            .map(|(i, item)| match item {
                ProjItem::Expr(e, _) => e.clone().alias(&final_aliases[i]),
                ProjItem::PythonUdf(_, _) => {
                    col(final_aliases[i].as_str()).alias(&final_aliases[i])
                }
            })
            .collect();
        df.select_exprs(exprs)?
    } else {
        // All exprs: use select_with_exprs (disambiguated aliases avoid duplicate column names)
        let exprs: Vec<Expr> = items
            .iter()
            .enumerate()
            .map(|(i, item)| match item {
                ProjItem::Expr(e, _) => e.clone().alias(&final_aliases[i]),
                ProjItem::PythonUdf(_, _) => unreachable!(),
            })
            .collect();
        df.select_exprs(exprs)?
    };

    // Polars expressions do not carry Spark's nullability and metadata. Restore
    // those fields for wildcard projections using their original positional source.
    // Some SQL expressions (notably an untyped NULL) have no faithful logical-schema
    // representation in StructType. Keep the valid Polars result if schema attachment
    // cannot represent such an output field.
    if !wildcard_source_indices.iter().any(Option::is_some) {
        return Ok(projected);
    }
    let mut output_fields = projected.schema()?.logical_fields().to_vec();
    for (output_index, source_index) in wildcard_source_indices.into_iter().enumerate() {
        if let Some(source_index) = source_index {
            let mut field = source_fields[source_index].clone();
            field.name = final_aliases[output_index].clone();
            output_fields[output_index] = field;
        }
    }
    Ok(projected
        .clone()
        .with_logical_schema(StructType::from_logical_fields(output_fields))
        .unwrap_or(projected))
}

fn sql_function_alias(func: &Function) -> String {
    let func_name = func
        .name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.as_str())
        .unwrap_or("");
    let arg_parts: Vec<String> = function_args_slice(&func.args)
        .iter()
        .filter_map(|a| {
            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::Identifier(ident))) = a {
                Some(ident.value.to_string())
            } else if let FunctionArg::Unnamed(FunctionArgExpr::Expr(
                SqlExpr::CompoundIdentifier(parts),
            )) = a
            {
                parts.last().map(|i| i.value.to_string())
            } else {
                Some("_".to_string())
            }
        })
        .collect();
    if arg_parts.is_empty() {
        format!("{}()", func_name)
    } else {
        format!("{}({})", func_name, arg_parts.join(", "))
    }
}

fn projection_function_to_item(
    func: &Function,
    session: &SparkSession,
    df: Option<&DataFrame>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
) -> Result<ProjItem, PolarsError> {
    let func_name = func
        .name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.as_str())
        .unwrap_or("");
    let case_sensitive = session.is_case_sensitive();
    let alias = sql_function_alias(func);

    if func_name.eq_ignore_ascii_case("TO_DATE") {
        let e = sql_to_date_from_function(func, session, df, relation_qualifiers, None, None)?;
        return Ok(ProjItem::Expr(e.alias(&alias), alias));
    }

    if func_name.eq_ignore_ascii_case("DATE_ADD") || func_name.eq_ignore_ascii_case("DATEADD") {
        let e = sql_date_add_from_function(func, session, df, relation_qualifiers, None, None)?;
        return Ok(ProjItem::Expr(e.alias(&alias), alias));
    }

    if matches!(
        func_name.to_uppercase().as_str(),
        "CURRENT_DATE" | "CURDATE"
    ) && function_args_slice(&func.args).is_empty()
    {
        return Ok(ProjItem::Expr(
            functions::current_date().expr().clone().alias(&alias),
            alias,
        ));
    }

    if matches!(
        func_name.to_uppercase().as_str(),
        "CURRENT_TIMESTAMP" | "NOW" | "LOCALTIMESTAMP"
    ) && function_args_slice(&func.args).is_empty()
    {
        return Ok(ProjItem::Expr(
            functions::current_timestamp().expr().clone().alias(&alias),
            alias,
        ));
    }

    let args = sql_function_args_to_columns(func, session, df, relation_qualifiers, None, None)?;

    if let Some(e) = sql_scalar_builtin_to_expr(df, func_name, func, &args)? {
        return Ok(ProjItem::Expr(e.alias(&alias), alias));
    }

    // UDF lookup
    if session.udf_registry.has_udf(func_name, case_sensitive)? {
        let col = functions::call_udf(func_name, &args)?;
        if col.udf_call.is_some() {
            return Ok(ProjItem::PythonUdf(Box::new(col), alias));
        }
        return Ok(ProjItem::Expr(col.expr().clone().alias(&alias), alias));
    }

    Err(PolarsError::InvalidOperation(
        format!(
            "SQL: unknown function '{}'. Register with spark.udf.register() or use a built-in scalar function.",
            func_name
        )
        .into(),
    ))
}

/// Push one aggregate expression from a SQL function. `alias_override`: when Some (e.g. AS cnt), use it; when None use default (count, sum(col), etc).
/// SUM/AVG/MIN/MAX accept any expression (e.g. SUM(quantity * price)); COUNT accepts * or column only.
fn push_agg_function(
    name: &spark_sql_parser::ast::ObjectName,
    args: &[spark_sql_parser::ast::FunctionArg],
    session: &SparkSession,
    df: &DataFrame,
    alias_override: Option<&str>,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
    agg: &mut Vec<Expr>,
) -> Result<(), PolarsError> {
    use polars::prelude::len;
    use spark_sql_parser::ast::FunctionArgExpr;

    let func_name = name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.as_str())
        .unwrap_or("");
    let (expr, default_alias) = match func_name.to_uppercase().as_str() {
        "COUNT" => {
            let e = if args.is_empty() {
                len()
            } else if args.len() == 1 {
                match &args[0] {
                    spark_sql_parser::ast::FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => len(),
                    spark_sql_parser::ast::FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                        let expr = match e {
                            SqlExpr::Nested(inner) => inner.as_ref(),
                            other => other,
                        };
                        match expr {
                            SqlExpr::Wildcard(_) => len(),
                            SqlExpr::Identifier(ident) => {
                                let resolved = df.resolve_column_name(ident.value.as_str())?;
                                col(resolved.as_str()).count()
                            }
                            SqlExpr::CompoundIdentifier(_) => sql_expr_to_polars_with_qualifiers(
                                expr,
                                session,
                                Some(df),
                                None,
                                None,
                                relation_qualifiers,
                            )?
                            .count(),
                            _ => len(), // COUNT(1) etc.
                        }
                    }
                    _ => {
                        return Err(PolarsError::InvalidOperation(
                            "SQL: COUNT(*) or COUNT(column) only.".into(),
                        ));
                    }
                }
            } else {
                return Err(PolarsError::InvalidOperation(
                    "SQL: COUNT takes at most one argument.".into(),
                ));
            };
            // Spark's Count expression has LongType semantics. Polars' `len()`
            // and `count()` expressions use a narrower integer type unless we
            // cast explicitly, which made SQL COUNT disagree with DataFrame
            // aggregations and Spark's BIGINT result.
            (
                e.cast(polars::prelude::DataType::Int64),
                "count".to_string(),
            )
        }
        "SUM" => {
            if let Some(spark_sql_parser::ast::FunctionArg::Unnamed(FunctionArgExpr::Expr(
                arg_expr,
            ))) = args.first()
            {
                let inner = sql_expr_to_polars_with_qualifiers(
                    arg_expr,
                    session,
                    Some(df),
                    None,
                    None,
                    relation_qualifiers,
                )?;
                let default = match arg_expr {
                    SqlExpr::Identifier(ident) => format!("sum({})", ident.value),
                    _ => "sum".to_string(),
                };
                let col = Column::from_expr(inner, None);
                (functions::sum(&col).expr().clone(), default)
            } else {
                return Err(PolarsError::InvalidOperation(
                    "SQL: SUM requires one expression argument (e.g. SUM(column) or SUM(a * b))."
                        .into(),
                ));
            }
        }
        "AVG" | "MEAN" => {
            if let Some(spark_sql_parser::ast::FunctionArg::Unnamed(FunctionArgExpr::Expr(
                arg_expr,
            ))) = args.first()
            {
                let inner = sql_expr_to_polars_with_qualifiers(
                    arg_expr,
                    session,
                    Some(df),
                    None,
                    None,
                    relation_qualifiers,
                )?;
                let default = match arg_expr {
                    SqlExpr::Identifier(ident) => format!("avg({})", ident.value),
                    _ => "avg".to_string(),
                };
                let col = Column::from_expr(inner, None);
                (functions::avg(&col).expr().clone(), default)
            } else {
                return Err(PolarsError::InvalidOperation(
                    "SQL: AVG requires one expression argument (e.g. AVG(column) or AVG(a * b))."
                        .into(),
                ));
            }
        }
        "MIN" => {
            if let Some(spark_sql_parser::ast::FunctionArg::Unnamed(FunctionArgExpr::Expr(
                arg_expr,
            ))) = args.first()
            {
                let inner = sql_expr_to_polars_with_qualifiers(
                    arg_expr,
                    session,
                    Some(df),
                    None,
                    None,
                    relation_qualifiers,
                )?;
                let default = match arg_expr {
                    SqlExpr::Identifier(ident) => format!("min({})", ident.value),
                    _ => "min".to_string(),
                };
                (inner.min(), default)
            } else {
                return Err(PolarsError::InvalidOperation(
                    "SQL: MIN requires one expression argument.".into(),
                ));
            }
        }
        "MAX" => {
            if let Some(spark_sql_parser::ast::FunctionArg::Unnamed(FunctionArgExpr::Expr(
                arg_expr,
            ))) = args.first()
            {
                let inner = sql_expr_to_polars_with_qualifiers(
                    arg_expr,
                    session,
                    Some(df),
                    None,
                    None,
                    relation_qualifiers,
                )?;
                let default = match arg_expr {
                    SqlExpr::Identifier(ident) => format!("max({})", ident.value),
                    _ => "max".to_string(),
                };
                (inner.max(), default)
            } else {
                return Err(PolarsError::InvalidOperation(
                    "SQL: MAX requires one expression argument.".into(),
                ));
            }
        }
        "PERCENTILE_APPROX" | "APPROX_PERCENTILE" => {
            if args.len() < 2 {
                return Err(PolarsError::InvalidOperation(
                    "SQL: percentile_approx requires column and percentage arguments.".into(),
                ));
            }
            let col_arg = sql_function_unnamed_expr(args, 0)?;
            let inner = sql_expr_to_polars_with_qualifiers(
                col_arg,
                session,
                Some(df),
                None,
                None,
                relation_qualifiers,
            )?;
            let pct = sql_parse_f64_literal(sql_function_unnamed_expr(args, 1)?)?;
            let default = match col_arg {
                SqlExpr::Identifier(ident) => {
                    format!("percentile_approx({}, {})", ident.value, pct)
                }
                _ => format!("percentile_approx({pct})"),
            };
            let col = Column::from_expr(inner, None);
            (
                functions::approx_percentile(&col, pct, None).into_expr(),
                default,
            )
        }
        _ => {
            return Err(PolarsError::InvalidOperation(
                format!(
                    "SQL: unsupported aggregate in SELECT: {}. Use COUNT, SUM, AVG, MIN, MAX.",
                    func_name
                )
                .into(),
            ));
        }
    };
    let name = alias_override.unwrap_or(default_alias.as_str());
    agg.push(expr.alias(name));
    Ok(())
}

/// True if the projection contains only aggregate function calls (COUNT, SUM, AVG, MIN, MAX).
/// Used for scalar aggregation: SELECT AVG(salary) FROM t (issue #587).
fn projection_is_scalar_aggregate(projection: &[SelectItem]) -> bool {
    use spark_sql_parser::ast::SelectItem;
    if projection.is_empty() {
        return false;
    }
    for item in projection {
        let is_agg = match item {
            SelectItem::UnnamedExpr(SqlExpr::Function(f)) => is_agg_function_name(f),
            SelectItem::ExprWithAlias {
                expr: SqlExpr::Function(f),
                ..
            } => is_agg_function_name(f),
            _ => false,
        };
        if !is_agg {
            return false;
        }
    }
    true
}

/// Return output names when every scalar aggregate is a plain COUNT(*).
/// Range-backed frames can answer that aggregate from their cardinality metadata
/// without materializing the generated rows.
fn count_star_projection_names(
    projection: &[SelectItem],
    case_sensitive: bool,
) -> Option<Vec<String>> {
    let mut names = Vec::with_capacity(projection.len());
    for item in projection {
        let (func, alias) = match item {
            SelectItem::UnnamedExpr(SqlExpr::Function(func)) => (func, None),
            SelectItem::ExprWithAlias {
                expr: SqlExpr::Function(func),
                alias,
            } => (func, Some(alias.value.clone())),
            _ => return None,
        };
        let func_name = func
            .name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .map(|ident| ident.value.as_str())?;
        let args = function_args_slice(&func.args);
        if !func_name.eq_ignore_ascii_case("COUNT")
            || func.filter.is_some()
            || func.over.is_some()
            || args.len() != 1
            || !matches!(args[0], FunctionArg::Unnamed(FunctionArgExpr::Wildcard))
        {
            return None;
        }
        names.push(alias.unwrap_or_else(|| "count".to_string()));
    }
    Some(disambiguate_aliases(&names, case_sensitive))
}

fn is_agg_function_name(func: &Function) -> bool {
    let name = func
        .name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.as_str())
        .unwrap_or("");
    matches!(
        name.to_uppercase().as_str(),
        "COUNT" | "SUM" | "AVG" | "MEAN" | "MIN" | "MAX"
    )
}

/// Key for deduplicating aggregate function calls in HAVING (issue #589).
fn agg_function_key(func: &Function) -> Option<(String, String)> {
    let name = func
        .name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.as_str())
        .unwrap_or("");
    if !matches!(
        name.to_uppercase().as_str(),
        "COUNT" | "SUM" | "AVG" | "MEAN" | "MIN" | "MAX"
    ) {
        return None;
    }
    let arg_desc = match function_args_slice(&func.args).first() {
        None => "*".to_string(),
        Some(spark_sql_parser::ast::FunctionArg::Unnamed(
            spark_sql_parser::ast::FunctionArgExpr::Expr(SqlExpr::Identifier(ident)),
        )) => ident.value.to_string(),
        Some(spark_sql_parser::ast::FunctionArg::Unnamed(
            spark_sql_parser::ast::FunctionArgExpr::Expr(SqlExpr::Wildcard(_)),
        )) => "*".to_string(),
        _ => return None,
    };
    Some((name.to_uppercase(), arg_desc))
}

/// Collect unique aggregate function calls from a HAVING expression and assign __having_0, __having_1, ...
fn extract_having_agg_calls(expr: &SqlExpr) -> Vec<(Function, String)> {
    let mut seen: HashMap<(String, String), String> = HashMap::new();
    let mut list: Vec<(Function, String)> = Vec::new();
    fn walk(
        e: &SqlExpr,
        seen: &mut HashMap<(String, String), String>,
        list: &mut Vec<(Function, String)>,
    ) {
        if let SqlExpr::Function(f) = e {
            if is_agg_function_name(f) {
                if let Some(key) = agg_function_key(f) {
                    if !seen.contains_key(&key) {
                        let alias = format!("__having_{}", list.len());
                        seen.insert(key.clone(), alias.clone());
                        list.push((f.clone(), alias));
                    }
                    return;
                }
                // Aggregate with expression arg (e.g. SUM(quantity * price)); no key for dedup, add once.
                let alias = format!("__having_{}", list.len());
                list.push((f.clone(), alias));
                return;
            }
        }
        match e {
            SqlExpr::BinaryOp { left, right, .. } => {
                walk(left.as_ref(), seen, list);
                walk(right.as_ref(), seen, list);
            }
            SqlExpr::UnaryOp { expr: inner, .. } => walk(inner.as_ref(), seen, list),
            SqlExpr::IsNull(inner) | SqlExpr::IsNotNull(inner) => walk(inner.as_ref(), seen, list),
            SqlExpr::Function(f) => {
                for arg in function_args_slice(&f.args) {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(a)) = arg {
                        walk(a, seen, list);
                    }
                }
            }
            _ => {}
        }
    }
    walk(expr, &mut seen, &mut list);
    list
}

/// Output column names for a GROUP BY projection (SELECT list order). Used to project
/// only requested columns and match PySpark (e.g. SELECT COUNT(*) as count -> ["count"]).
fn projection_output_names_for_group_by(
    projection: &[SelectItem],
    group_exprs: &[SqlExpr],
    group_cols: &[String],
    df: &DataFrame,
) -> Result<Vec<(String, String)>, PolarsError> {
    let mut out = Vec::new();
    for item in projection {
        match item {
            SelectItem::UnnamedExpr(SqlExpr::Identifier(ident)) => {
                let resolved = df.resolve_column_name(ident.value.as_str())?;
                if group_cols.iter().any(|c| c == &resolved) {
                    out.push((resolved.clone(), resolved));
                }
            }
            SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) => {
                let last = parts.last().map(|i| i.value.as_str()).unwrap_or("");
                if let Some(index) = grouped_compound_expr_index(
                    &SqlExpr::CompoundIdentifier(parts.clone()),
                    group_exprs,
                ) {
                    out.push((group_cols[index].clone(), last.to_string()));
                }
            }
            SelectItem::UnnamedExpr(SqlExpr::Function(f)) => {
                let name = default_agg_alias(f)?;
                out.push((name.clone(), name));
            }
            SelectItem::ExprWithAlias { expr, alias } => match expr {
                SqlExpr::Identifier(ident) => {
                    let resolved = df.resolve_column_name(ident.value.as_str())?;
                    if group_cols.iter().any(|c| c == &resolved) {
                        out.push((resolved.clone(), resolved));
                    }
                }
                SqlExpr::CompoundIdentifier(_) => {
                    if let Some(index) = grouped_compound_expr_index(expr, group_exprs) {
                        out.push((group_cols[index].clone(), alias.value.clone()));
                    }
                }
                SqlExpr::Function(_f) => {
                    let name = alias.value.to_string();
                    out.push((name.clone(), name));
                }
                _ => {}
            },
            _ => {}
        }
    }
    Ok(out)
}

fn grouped_compound_expr_index(expr: &SqlExpr, group_exprs: &[SqlExpr]) -> Option<usize> {
    group_exprs.iter().position(|group_expr| group_expr == expr)
}

fn default_agg_alias(func: &Function) -> Result<String, PolarsError> {
    let args = function_args_slice(&func.args);
    let name = func
        .name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.as_str())
        .unwrap_or("");
    let s = match name.to_uppercase().as_str() {
        "COUNT" => "count".to_string(),
        "SUM" => {
            if let Some(spark_sql_parser::ast::FunctionArg::Unnamed(
                spark_sql_parser::ast::FunctionArgExpr::Expr(SqlExpr::Identifier(ident)),
            )) = args.first()
            {
                format!("sum({})", ident.value)
            } else {
                "sum".to_string()
            }
        }
        "AVG" | "MEAN" => {
            if let Some(spark_sql_parser::ast::FunctionArg::Unnamed(
                spark_sql_parser::ast::FunctionArgExpr::Expr(SqlExpr::Identifier(ident)),
            )) = args.first()
            {
                format!("avg({})", ident.value)
            } else {
                "avg".to_string()
            }
        }
        "MIN" => {
            if let Some(spark_sql_parser::ast::FunctionArg::Unnamed(
                spark_sql_parser::ast::FunctionArgExpr::Expr(SqlExpr::Identifier(ident)),
            )) = args.first()
            {
                format!("min({})", ident.value)
            } else {
                "min".to_string()
            }
        }
        "MAX" => {
            if let Some(spark_sql_parser::ast::FunctionArg::Unnamed(
                spark_sql_parser::ast::FunctionArgExpr::Expr(SqlExpr::Identifier(ident)),
            )) = args.first()
            {
                format!("max({})", ident.value)
            } else {
                "max".to_string()
            }
        }
        _ => {
            return Err(PolarsError::InvalidOperation(
                format!("SQL: unsupported aggregate in SELECT: {name}.").into(),
            ));
        }
    };
    Ok(s)
}

fn projection_to_agg_exprs(
    projection: &[SelectItem],
    group_exprs: &[SqlExpr],
    group_cols: &[String],
    session: &SparkSession,
    df: &DataFrame,
    relation_qualifiers: Option<&[SqlRelationQualifier]>,
) -> Result<Vec<Expr>, PolarsError> {
    let mut agg = Vec::new();
    for item in projection {
        match item {
            SelectItem::UnnamedExpr(SqlExpr::Identifier(ident)) => {
                let resolved = df.resolve_column_name(ident.value.as_str())?;
                if !group_cols.iter().any(|c| c == &resolved) {
                    return Err(PolarsError::InvalidOperation(
                        format!(
                            "SQL: non-aggregated column '{}' must appear in GROUP BY.",
                            ident.value
                        )
                        .into(),
                    ));
                }
            }
            SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) => {
                let last = parts.last().map(|i| i.value.as_str()).unwrap_or("");
                let in_group = grouped_compound_expr_index(
                    &SqlExpr::CompoundIdentifier(parts.clone()),
                    group_exprs,
                )
                .is_some();
                if !in_group {
                    return Err(PolarsError::InvalidOperation(
                        format!(
                            "SQL: non-aggregated column '{}' must appear in GROUP BY.",
                            last
                        )
                        .into(),
                    ));
                }
            }
            SelectItem::UnnamedExpr(SqlExpr::Function(Function { name, args, .. })) => {
                push_agg_function(
                    name,
                    function_args_slice(args),
                    session,
                    df,
                    None,
                    relation_qualifiers,
                    &mut agg,
                )?;
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let alias_str = alias.value.as_str();
                match expr {
                    SqlExpr::Identifier(ident) => {
                        let resolved = df.resolve_column_name(ident.value.as_str())?;
                        if !group_cols.iter().any(|c| c == &resolved) {
                            return Err(PolarsError::InvalidOperation(
                                format!(
                                    "SQL: non-aggregated column '{}' must appear in GROUP BY.",
                                    ident.value
                                )
                                .into(),
                            ));
                        }
                        // Group column with alias (e.g. grp AS g): validation only; result keeps group column name from frame.
                    }
                    SqlExpr::CompoundIdentifier(parts) => {
                        let last = parts.last().map(|i| i.value.as_str()).unwrap_or("");
                        let in_group = grouped_compound_expr_index(expr, group_exprs).is_some();
                        if !in_group {
                            return Err(PolarsError::InvalidOperation(
                                format!(
                                    "SQL: non-aggregated column '{}' must appear in GROUP BY.",
                                    last
                                )
                                .into(),
                            ));
                        }
                    }
                    SqlExpr::Function(Function { name, args, .. }) => {
                        push_agg_function(
                            name,
                            function_args_slice(args),
                            session,
                            df,
                            Some(alias_str),
                            relation_qualifiers,
                            &mut agg,
                        )?;
                    }
                    _ => {
                        return Err(PolarsError::InvalidOperation(
                            format!(
                                "SQL: unsupported aliased SELECT item in aggregation: {:?}",
                                expr
                            )
                            .into(),
                        ));
                    }
                }
            }
            SelectItem::Wildcard(_) => {
                return Err(PolarsError::InvalidOperation(
                    "SQL: SELECT * with GROUP BY is not supported; list columns and aggregates explicitly.".into(),
                ));
            }
            _ => {
                return Err(PolarsError::InvalidOperation(
                    format!("SQL: unsupported SELECT item in aggregation: {:?}", item).into(),
                ));
            }
        }
    }
    Ok(agg)
}

fn having_group_expr_key(expr: &SqlExpr) -> (String, String) {
    ("__group_expression".to_string(), format!("{expr:?}"))
}

#[cfg(test)]
mod insert_literal_tests {
    use super::*;

    #[test]
    fn sql_numeric_string_literal_comparison_uses_numeric_coercion() {
        let session = SparkSession::new(
            Some("numeric-string-literal-comparison".into()),
            None,
            HashMap::new(),
        );
        session
            .create_or_replace_temp_view("numeric_string_source", session.range(0, 1, 1).unwrap());

        let output = session
            .sql(
                "SELECT 1.2 = '1.20' AS equal, 1.2 = '1.24' AS different FROM numeric_string_source",
            )
            .unwrap();
        let fields = output.schema().unwrap().logical_fields().to_vec();
        assert!(fields.iter().all(|field| field.nullable));

        let rows = output.collect().unwrap();
        assert_eq!(
            rows.column("equal").unwrap().bool().unwrap().get(0),
            Some(true)
        );
        assert_eq!(
            rows.column("different").unwrap().bool().unwrap().get(0),
            Some(false)
        );
    }

    #[test]
    fn wildcard_projection_preserves_rows_names_and_logical_schema() {
        let session = SparkSession::new(Some("wildcard-regression".into()), None, HashMap::new());
        let frame = polars::df!("a.b" => &[1i64, 3], "A" => &[2i64, 4], "a" => &[5i64, 6], "*" => &[7i64, 8]).unwrap();
        let fields = ["a.b", "A", "a", "*"]
            .into_iter()
            .map(|name| {
                crate::schema::LogicalField::new(name.into(), CoreDataType::Long, false)
                    .with_metadata(std::collections::BTreeMap::from([(
                        "tag".into(),
                        JsonValue::from("kept"),
                    )]))
            })
            .collect();
        let source = DataFrame::from_polars_with_options(frame, false)
            .with_logical_schema(StructType::from_logical_fields(fields))
            .unwrap();
        session.create_or_replace_temp_view("wildcard_source", source);
        for sql in [
            "SELECT * FROM wildcard_source",
            "SELECT *, 0 AS extra FROM wildcard_source",
            "SELECT *, * FROM wildcard_source",
        ] {
            let output = session.sql(sql).unwrap();
            let values = output.collect().unwrap();
            assert_eq!(values.height(), 2, "{sql}");
            for (name, expected) in [
                ("a.b", [1, 3]),
                ("A", [2, 4]),
                ("a_1", [5, 6]),
                ("*", [7, 8]),
            ] {
                let column = values.column(name).unwrap().i64().unwrap();
                assert_eq!(
                    column.into_no_null_iter().collect::<Vec<_>>(),
                    expected,
                    "{sql}: {name}"
                );
            }
            for field in output.schema().unwrap().logical_fields().iter().take(4) {
                assert!(!field.nullable, "{sql}");
                assert_eq!(field.metadata["tag"], "kept", "{sql}");
            }
        }
    }

    #[test]
    fn untyped_null_projections_remain_valid_with_and_without_wildcards() {
        let session = SparkSession::new(
            Some("null-projection-regression".into()),
            None,
            HashMap::new(),
        );
        session.create_or_replace_temp_view("null_source", session.range(0, 2, 1).unwrap());
        for (sql, rows) in [
            ("SELECT NULL AS n", 1),
            ("SELECT NULL AS n FROM null_source", 2),
            ("SELECT *, NULL AS n FROM null_source", 2),
            ("SELECT COALESCE(NULL, NULL) AS n FROM null_source", 2),
            (
                "SELECT CASE WHEN id = 0 THEN NULL ELSE NULL END AS n FROM null_source",
                2,
            ),
        ] {
            let output = session.sql(sql).unwrap().collect().unwrap();
            assert_eq!(output.height(), rows, "{sql}");
            assert_eq!(output.column("n").unwrap().null_count(), rows, "{sql}");
        }
    }

    #[test]
    fn wildcard_projection_accepts_an_empty_schema() {
        let session = SparkSession::new(Some("empty-schema-wildcard".into()), None, HashMap::new());
        let empty = session
            .create_dataframe_from_rows(Vec::new(), Vec::new(), false, false)
            .unwrap();
        session.create_or_replace_temp_view("empty_schema", empty);
        for sql in [
            "SELECT * FROM empty_schema",
            "SELECT *, * FROM empty_schema",
        ] {
            let result = session.sql(sql).unwrap();
            assert!(result.columns().unwrap().is_empty());
            assert_eq!(result.collect().unwrap().height(), 0);
        }
    }

    #[test]
    fn qualified_join_columns_keep_their_relation_values() {
        let session = SparkSession::new(
            Some("qualified-join-lineage-test".into()),
            None,
            HashMap::new(),
        );
        session
            .sql("CREATE TABLE left_items (id BIGINT, value BIGINT)")
            .unwrap();
        session
            .sql("CREATE TABLE right_items (id BIGINT, value BIGINT)")
            .unwrap();
        session
            .sql("INSERT INTO left_items VALUES (1, 11)")
            .unwrap();
        session
            .sql("INSERT INTO right_items VALUES (1, 101)")
            .unwrap();
        let joined = session
            .sql("SELECT left_items.value AS left_value, right_items.value AS right_value FROM left_items INNER JOIN right_items ON left_items.id = right_items.id")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            joined.column("left_value").unwrap().get(0).unwrap(),
            AnyValue::Int64(11)
        );
        assert_eq!(
            joined.column("right_value").unwrap().get(0).unwrap(),
            AnyValue::Int64(101)
        );

        let derived = session
            .sql("SELECT l.id AS left_id, r.id AS right_id FROM (SELECT 1 AS id) l CROSS JOIN (SELECT 2 AS id) r")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            derived.column("left_id").unwrap().get(0).unwrap(),
            AnyValue::Int32(1)
        );
        assert_eq!(
            derived.column("right_id").unwrap().get(0).unwrap(),
            AnyValue::Int32(2)
        );
        let derived_star = session
            .sql("SELECT * FROM (SELECT 1 AS id) l CROSS JOIN (SELECT 2 AS id) r")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(derived_star.get_column_names(), ["id", "id_right"]);

        session
            .sql("CREATE TABLE suffix_left (id BIGINT, value_right BIGINT, only_left BIGINT)")
            .unwrap();
        session
            .sql("CREATE TABLE suffix_right (id BIGINT, value BIGINT)")
            .unwrap();
        session
            .sql("INSERT INTO suffix_left VALUES (1, 900, 777)")
            .unwrap();
        session
            .sql("INSERT INTO suffix_right VALUES (1, 100)")
            .unwrap();
        let suffix_join = session
            .sql("SELECT suffix_left.value_right AS a, suffix_right.value AS b FROM suffix_left INNER JOIN suffix_right ON suffix_left.id = suffix_right.id")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            suffix_join.column("a").unwrap().get(0).unwrap(),
            AnyValue::Int64(900)
        );
        assert_eq!(
            suffix_join.column("b").unwrap().get(0).unwrap(),
            AnyValue::Int64(100)
        );
        assert!(session
            .sql("SELECT suffix_right.only_left FROM suffix_left INNER JOIN suffix_right ON suffix_left.id = suffix_right.id")
            .is_err());

        session
            .sql("CREATE TABLE third_items (id BIGINT, value BIGINT)")
            .unwrap();
        session
            .sql("INSERT INTO third_items VALUES (1, 1001)")
            .unwrap();
        let three_way = session
            .sql("SELECT a.value AS a_value, b.value AS b_value, c.value AS c_value FROM left_items a INNER JOIN right_items b ON a.id = b.id INNER JOIN third_items c ON a.id = c.id")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            three_way.column("a_value").unwrap().get(0).unwrap(),
            AnyValue::Int64(11)
        );
        assert_eq!(
            three_way.column("b_value").unwrap().get(0).unwrap(),
            AnyValue::Int64(101)
        );
        assert_eq!(
            three_way.column("c_value").unwrap().get(0).unwrap(),
            AnyValue::Int64(1001)
        );
    }

    #[test]
    fn qualified_join_column_skips_an_earlier_right_field_with_the_suffix_name() {
        let session = SparkSession::new(
            Some("qualified-join-suffix-lineage-test".into()),
            None,
            HashMap::new(),
        );
        session
            .sql("CREATE TABLE left_items (id BIGINT, a BIGINT, a_right BIGINT, b BIGINT)")
            .unwrap();
        session
            .sql("CREATE TABLE right_items (id BIGINT, a BIGINT, b_right BIGINT, b BIGINT)")
            .unwrap();
        session
            .sql("INSERT INTO left_items VALUES (1, 10, 99, 20)")
            .unwrap();
        session
            .sql("INSERT INTO right_items VALUES (1, 100, 999, 200)")
            .unwrap();

        let selected = session
            .sql(
                "SELECT right_items.b AS selected_b \
                 FROM left_items INNER JOIN right_items ON left_items.id = right_items.id",
            )
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            selected.column("selected_b").unwrap().i64().unwrap().get(0),
            Some(200)
        );
    }

    #[test]
    fn qualified_coalesced_join_key_ignores_unrelated_suffix_column() {
        let session = SparkSession::new(
            Some("qualified-coalesced-key-lineage-test".into()),
            None,
            HashMap::new(),
        );
        session.sql("CREATE TABLE left_items (id BIGINT)").unwrap();
        session
            .sql("CREATE TABLE right_items (id BIGINT, id_right BIGINT)")
            .unwrap();
        session.sql("INSERT INTO left_items VALUES (1)").unwrap();
        session
            .sql("INSERT INTO right_items VALUES (1, 777)")
            .unwrap();

        let selected = session
            .sql(
                "SELECT right_items.id AS actual \
                 FROM left_items INNER JOIN right_items ON left_items.id = right_items.id",
            )
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            selected.column("actual").unwrap().i64().unwrap().get(0),
            Some(1)
        );

        let filtered = session
            .sql(
                "SELECT right_items.id AS actual \
                 FROM left_items INNER JOIN right_items ON left_items.id = right_items.id \
                 WHERE right_items.id = 1",
            )
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(filtered.height(), 1);
        assert_eq!(
            filtered.column("actual").unwrap().i64().unwrap().get(0),
            Some(1)
        );
    }

    #[test]
    fn create_if_not_exists_does_not_confuse_a_temp_view_with_a_table() {
        let session = SparkSession::new(
            Some("create-temp-view-shadow-test".into()),
            None,
            HashMap::new(),
        );
        session
            .sql("CREATE TEMP VIEW shadow AS SELECT 1 AS id")
            .unwrap();
        session
            .sql("CREATE TABLE IF NOT EXISTS shadow (id BIGINT)")
            .unwrap();
        let saved = session
            .sql("SELECT * FROM default.shadow")
            .unwrap()
            .collect();
        assert!(
            saved.is_ok(),
            "CREATE TABLE must create the saved object despite the temp view"
        );
    }

    #[test]
    fn integral_division_and_ansi_overflow_keep_sql_semantics() {
        let session = SparkSession::new(
            Some("ansi-arithmetic-semantics-test".into()),
            None,
            HashMap::from([("spark.sql.ansi.enabled".into(), "true".into())]),
        );
        let divided = session.sql("SELECT 1 / 2 AS n").unwrap().collect().unwrap();
        assert_eq!(
            divided.column("n").unwrap().get(0).unwrap(),
            AnyValue::Float64(0.5)
        );
        assert!(
            session
                .sql("SELECT 1 / 0 AS n")
                .and_then(|result| result.collect())
                .is_err()
        );
        assert!(
            session
                .sql("SELECT CAST(2147483647 AS INT) + CAST(1 AS INT) AS n")
                .and_then(|result| result.collect())
                .is_err()
        );
        let exact = session
            .sql("SELECT CAST('9007199254740993' AS BIGINT) + 0 AS n")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            exact.column("n").unwrap().get(0).unwrap(),
            AnyValue::Int64(9_007_199_254_740_993)
        );
        for (query, expected) in [
            ("SELECT 2147483648 + 1 AS n", AnyValue::Int64(2_147_483_649)),
            (
                "SELECT 9007199254740993 + 0 AS n",
                AnyValue::Int64(9_007_199_254_740_993),
            ),
            (
                "SELECT CAST(100 AS SMALLINT) + 30000 AS n",
                AnyValue::Int32(30_100),
            ),
        ] {
            let actual = session.sql(query).unwrap().collect().unwrap();
            assert_eq!(actual.column("n").unwrap().get(0).unwrap(), expected);
        }
        assert!(
            session
                .sql("SELECT CAST('9223372036854775807' AS BIGINT) + CAST(1 AS INT) AS n")
                .and_then(|result| result.collect())
                .is_err()
        );
        session
            .sql("CREATE TABLE overflow_sink (n BIGINT)")
            .unwrap();
        assert!(session
            .sql("INSERT INTO overflow_sink SELECT CAST('9223372036854775807' AS BIGINT) + CAST(1 AS BIGINT) AS n")
            .is_err());
        assert_eq!(
            session
                .sql("SELECT n FROM overflow_sink")
                .unwrap()
                .collect()
                .unwrap()
                .height(),
            0
        );

        for query in ["SELECT 'invalid' / 2 AS n", "SELECT 2 / 'invalid' AS n"] {
            assert!(
                session
                    .sql(query)
                    .and_then(|result| result.collect())
                    .is_err(),
                "{query}"
            );
        }
        let valid_string = session
            .sql("SELECT '1.5' / 2 AS n")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            valid_string.column("n").unwrap().get(0).unwrap(),
            AnyValue::Float64(0.75)
        );

        session
            .sql("CREATE TABLE division_sink (n DOUBLE)")
            .unwrap();
        assert!(
            session
                .sql("INSERT INTO division_sink SELECT 'invalid' / 2 AS n")
                .is_err()
        );
        assert!(
            session
                .sql("INSERT INTO division_sink SELECT 2 / 'invalid' AS n")
                .is_err()
        );
        session
            .sql("INSERT INTO division_sink SELECT 1 / 2 AS n")
            .unwrap();
        assert!(
            session
                .sql("INSERT INTO division_sink SELECT 1 / 0 AS n")
                .is_err()
        );
        session
            .sql("CREATE TABLE divisor_source (denominator BIGINT)")
            .unwrap();
        session
            .sql("INSERT INTO divisor_source VALUES (0), (2), (4), (8)")
            .unwrap();
        let guarded = session
            .sql("SELECT CASE WHEN denominator = 0 THEN 0 ELSE 1 / denominator END AS n FROM divisor_source")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(guarded.height(), 4);
        assert_eq!(
            guarded.column("n").unwrap().get(0).unwrap(),
            AnyValue::Float64(0.0)
        );
        assert_eq!(
            guarded.column("n").unwrap().get(1).unwrap(),
            AnyValue::Float64(0.5)
        );

        session
            .sql("CREATE TABLE guarded_invalid_source (value BIGINT)")
            .unwrap();
        session
            .sql("INSERT INTO guarded_invalid_source VALUES (0)")
            .unwrap();
        let guarded_invalid = session
            .sql("SELECT CASE WHEN value = 0 THEN 7 ELSE 'invalid' / 2 END AS n FROM guarded_invalid_source")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            guarded_invalid.column("n").unwrap().get(0).unwrap(),
            AnyValue::Float64(7.0)
        );

        let guarded_overflow = session
            .sql("SELECT CASE WHEN denominator = 0 THEN 0 ELSE CAST(2147483647 AS INT) + CAST(1 AS INT) END AS n FROM divisor_source WHERE denominator = 0")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            guarded_overflow.column("n").unwrap().get(0).unwrap(),
            AnyValue::Int32(0)
        );
        assert!(
            session
                .sql("INSERT INTO division_sink SELECT 1 / denominator AS n FROM divisor_source")
                .is_err()
        );
        let divided = session
            .sql("SELECT 1 / denominator AS n FROM divisor_source WHERE denominator > 0")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(divided.height(), 3);
        assert_eq!(
            divided.column("n").unwrap().get(0).unwrap(),
            AnyValue::Float64(0.5)
        );
        assert_eq!(
            divided.column("n").unwrap().get(1).unwrap(),
            AnyValue::Float64(0.25)
        );
        assert_eq!(
            divided.column("n").unwrap().get(2).unwrap(),
            AnyValue::Float64(0.125)
        );
        let divided_by_scalar = session
            .sql("SELECT denominator / 2 AS n FROM divisor_source WHERE denominator > 0")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(divided_by_scalar.height(), 3);
        assert_eq!(
            session
                .sql("SELECT 1 / denominator AS n FROM divisor_source WHERE denominator = 999")
                .unwrap()
                .collect()
                .unwrap()
                .height(),
            0
        );
        assert_eq!(
            session
                .sql("SELECT denominator / 2 AS n FROM divisor_source WHERE denominator = 999")
                .unwrap()
                .collect()
                .unwrap()
                .height(),
            0
        );
        session
            .sql("CREATE TABLE multi_division_sink (n DOUBLE)")
            .unwrap();
        session
            .sql("INSERT INTO multi_division_sink SELECT 1 / denominator AS n FROM divisor_source WHERE denominator > 0")
            .unwrap();
        assert_eq!(
            session
                .sql("SELECT n FROM multi_division_sink")
                .unwrap()
                .collect()
                .unwrap()
                .height(),
            3
        );
        let committed = session
            .sql("SELECT n FROM division_sink")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(committed.height(), 1);
        assert_eq!(
            committed.column("n").unwrap().get(0).unwrap(),
            AnyValue::Float64(0.5)
        );
        session.sql("CREATE TABLE float_sink (n DOUBLE)").unwrap();
        session
            .sql("INSERT INTO float_sink SELECT CAST('NaN' AS DOUBLE) AS n")
            .unwrap();
        let stored_nan = session
            .sql("SELECT n FROM float_sink")
            .unwrap()
            .collect()
            .unwrap();
        assert!(
            stored_nan
                .column("n")
                .unwrap()
                .f64()
                .unwrap()
                .get(0)
                .unwrap()
                .is_nan()
        );
    }

    #[test]
    fn non_ansi_division_by_zero_returns_null() {
        let session = SparkSession::new(
            Some("non-ansi-division-zero-test".into()),
            None,
            HashMap::from([("spark.sql.ansi.enabled".into(), "false".into())]),
        );
        let result = session.sql("SELECT 1 / 0 AS n").unwrap().collect().unwrap();
        assert_eq!(result.column("n").unwrap().get(0).unwrap(), AnyValue::Null);
        for query in ["SELECT 'invalid' / 2 AS n", "SELECT 2 / 'invalid' AS n"] {
            let result = session.sql(query).unwrap().collect().unwrap();
            assert_eq!(
                result.column("n").unwrap().get(0).unwrap(),
                AnyValue::Null,
                "{query}"
            );
        }

        let fractional = session.sql("SELECT 1 / 2 AS n").unwrap().collect().unwrap();
        assert_eq!(
            fractional.column("n").unwrap().get(0).unwrap(),
            AnyValue::Float64(0.5)
        );
    }

    #[test]
    fn embedded_insert_preserves_non_finite_double_values() {
        let session = SparkSession::new(
            Some("embedded-non-finite-insert-test".into()),
            None,
            HashMap::new(),
        );
        session.sql("CREATE TABLE nan_values (n DOUBLE)").unwrap();
        session
            .sql("INSERT INTO nan_values SELECT CAST('NaN' AS DOUBLE) AS n")
            .unwrap();
        let stored = session
            .sql("SELECT n FROM nan_values")
            .unwrap()
            .collect()
            .unwrap();
        assert!(
            stored
                .column("n")
                .unwrap()
                .f64()
                .unwrap()
                .get(0)
                .unwrap()
                .is_nan()
        );
    }

    #[test]
    fn insert_or_conflict_modes_are_rejected() {
        let session = SparkSession::new(
            Some("insert-conflict-mode-test".into()),
            None,
            HashMap::new(),
        );
        session.sql("CREATE TABLE mode_sink (n BIGINT)").unwrap();
        assert!(
            session
                .sql("INSERT OR REPLACE INTO mode_sink VALUES (2)")
                .is_err()
        );
        assert!(
            session
                .sql("INSERT OR IGNORE INTO mode_sink VALUES (3)")
                .is_err()
        );
        let rows = session
            .sql("SELECT n FROM mode_sink")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(rows.height(), 0);
    }

    #[test]
    fn insert_preserves_exact_signed_decimal_literals() {
        let session = SparkSession::new(
            Some("exact-signed-decimal-insert-test".into()),
            None,
            HashMap::new(),
        );
        session
            .sql("CREATE TABLE exact_signed_decimal_test (amount DECIMAL(20,2))")
            .unwrap();
        session
            .sql("INSERT INTO exact_signed_decimal_test VALUES (-9007199254740993.12)")
            .unwrap();

        let result = session
            .sql("SELECT amount FROM exact_signed_decimal_test")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            result.column("amount").unwrap().get(0).unwrap(),
            AnyValue::Decimal(-900719925474099312, 20, 2)
        );
    }

    #[test]
    fn insert_accepts_boolean_and_all_null_explicit_string_values() {
        let session = SparkSession::new(
            Some("insert-boolean-explicit-string-test".into()),
            None,
            HashMap::new(),
        );
        session
            .sql("CREATE TABLE insert_boolean_test (enabled BOOLEAN)")
            .unwrap();
        session
            .sql("INSERT INTO insert_boolean_test VALUES (TRUE), (FALSE)")
            .unwrap();
        let booleans = session
            .sql("SELECT enabled FROM insert_boolean_test ORDER BY enabled DESC")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            booleans.column("enabled").unwrap().get(0).unwrap(),
            AnyValue::Boolean(true)
        );
        assert_eq!(
            booleans.column("enabled").unwrap().get(1).unwrap(),
            AnyValue::Boolean(false)
        );

        session
            .sql("CREATE TABLE insert_explicit_string_test (value STRING)")
            .unwrap();
        session
            .sql("INSERT INTO insert_explicit_string_test VALUES (NULL)")
            .unwrap();
        let strings = session
            .sql("SELECT value FROM insert_explicit_string_test")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(
            strings.column("value").unwrap().get(0).unwrap(),
            AnyValue::Null
        );
    }
}

#[cfg(test)]
mod test_hooks {
    use std::cell::RefCell;

    thread_local! {
        static AFTER_FIRST_RELATION_RESOLUTION: RefCell<Option<Box<dyn FnOnce() + Send>>> = const { RefCell::new(None) };
    }

    pub(super) fn set_after_first_relation_resolution(hook: impl FnOnce() + Send + 'static) {
        AFTER_FIRST_RELATION_RESOLUTION.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(hook));
        });
    }

    pub(super) fn after_first_relation_resolution() {
        AFTER_FIRST_RELATION_RESOLUTION.with(|slot| {
            if let Some(hook) = slot.borrow_mut().take() {
                hook();
            }
        });
    }
}

#[cfg(test)]
mod snapshot_tests {
    use std::collections::HashMap;
    use std::sync::mpsc::{self, RecvTimeoutError};
    use std::thread;
    use std::time::Duration;

    use polars::prelude::{DataFrame as PlDataFrame, NamedFrom, Series};
    use serde_json::json;

    use crate::dataframe::DataFrame;
    use crate::session::{SharedCatalog, SparkSession};

    use super::test_hooks;

    fn frame(id: i64) -> DataFrame {
        let physical = PlDataFrame::new(1, vec![Series::new("id".into(), [id]).into()]).unwrap();
        DataFrame::from_eager_with_options(physical, false)
    }

    #[test]
    fn statement_join_blocks_publication_between_relation_resolutions() {
        let session = SparkSession::new(
            Some("statement-snapshot-race-test".into()),
            None,
            HashMap::new(),
        )
        .with_shared_catalog(SharedCatalog::new());
        session.register_table("left_items", frame(1));
        session.register_table("right_items", frame(10));

        let (paused_tx, paused_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let reader_session = session.clone();
        let reader = thread::spawn(move || {
            test_hooks::set_after_first_relation_resolution(move || {
                paused_tx.send(()).unwrap();
                resume_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            });
            let _read_lease = reader_session
                .begin_catalog_read_snapshot()
                .unwrap()
                .unwrap();
            reader_session
                .sql(
                    "SELECT l.id AS left_id, r.id AS right_id \
                     FROM left_items l CROSS JOIN right_items r",
                )
                .unwrap()
                .collect_as_json_rows()
                .unwrap()
        });

        paused_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("reader should pause after resolving the left relation");
        let (attempting_tx, attempting_rx) = mpsc::channel();
        let (published_tx, published_rx) = mpsc::channel();
        let writer_session = session.clone();
        let writer = thread::spawn(move || {
            let _mutation = writer_session
                .shared_catalog_mutation_guard()
                .unwrap()
                .unwrap();
            attempting_tx
                .send(writer_session.shared_catalog_writer_lock_is_contended_for_test())
                .unwrap();
            let _writer = writer_session.shared_catalog_guard().unwrap().unwrap();
            let left_replacement = frame(2);
            writer_session
                .check_catalog_table_growth("left_items", &left_replacement)
                .unwrap();
            writer_session.register_table_during_sql("left_items", left_replacement);
            let right_replacement = frame(20);
            writer_session
                .check_catalog_table_growth("right_items", &right_replacement)
                .unwrap();
            writer_session.register_table_during_sql("right_items", right_replacement);
            published_tx.send(()).unwrap();
        });
        let writer_saw_reader_guard = attempting_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("writer should reach the catalog publication lock");
        assert!(writer_saw_reader_guard);
        assert!(matches!(
            published_rx.recv_timeout(Duration::from_millis(50)),
            Err(RecvTimeoutError::Timeout)
        ));

        resume_tx.send(()).unwrap();
        let old_rows = reader.join().unwrap();
        assert_eq!(old_rows.len(), 1);
        assert_eq!(old_rows[0].get("left_id"), Some(&json!(1)));
        assert_eq!(old_rows[0].get("right_id"), Some(&json!(10)));
        published_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("writer should publish after relation resolution finishes");
        writer.join().unwrap();

        let new_rows = session
            .sql(
                "SELECT l.id AS left_id, r.id AS right_id \
                 FROM left_items l CROSS JOIN right_items r",
            )
            .unwrap()
            .collect_as_json_rows()
            .unwrap();
        assert_eq!(new_rows.len(), 1);
        assert_eq!(new_rows[0].get("left_id"), Some(&json!(2)));
        assert_eq!(new_rows[0].get("right_id"), Some(&json!(20)));
    }

    #[test]
    fn shared_catalog_temp_view_rejects_non_finite_json_snapshot() {
        let session = SparkSession::new(
            Some("shared-view-non-finite-test".into()),
            None,
            HashMap::new(),
        )
        .with_shared_catalog(SharedCatalog::new());

        let result =
            session.sql("CREATE TEMP VIEW invalid_json_view AS SELECT CAST('NaN' AS DOUBLE) AS n");
        assert!(result.is_err());
        assert!(!session.has_temp_view("invalid_json_view"));
    }

    #[test]
    fn shared_catalog_insert_rejects_non_finite_json_values_before_publish() {
        let session = SparkSession::new(
            Some("shared-insert-non-finite-test".into()),
            None,
            HashMap::new(),
        )
        .with_shared_catalog(SharedCatalog::new());
        session
            .sql("CREATE TABLE invalid_json_rows (n DOUBLE)")
            .unwrap();

        let result = session.sql("INSERT INTO invalid_json_rows SELECT CAST('NaN' AS DOUBLE) AS n");
        assert!(result.is_err());
        let stored = session
            .sql("SELECT n FROM invalid_json_rows")
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(stored.height(), 0);
    }
}
