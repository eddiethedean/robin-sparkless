//! GroupBy and aggregation operations.

use super::DataFrame;
use crate::column::Column;
use crate::dataframe::resolve_column_with_schema as resolve_column_with_schema_df;
use polars::prelude::{
    DataFrame as PlDataFrame, DataType, Expr, LazyFrame, LazyGroupBy, NULL, NamedFrom, PlSmallStr,
    PolarsError, Schema, SchemaNamesAndDtypes, Series, col, len, lit, when,
};
use polars_plan::dsl::AggExpr;
use std::collections::HashMap;

/// PySpark-style name for Cast expressions in agg (e.g. "CAST(avg(value) AS STRING)").
/// Returns (cast_name, inner_name) so callers can keep user aliases (issue #1255).
/// Unwrap outer Alias(es) so we detect Cast when expr is Alias(Alias(Cast(...), _), _) or Alias(Cast(...), _).
fn pyspark_style_cast_agg_name(expr: &Expr) -> Option<(String, String)> {
    let mut top: &Expr = expr;
    while let Expr::Alias(e, _) = top {
        top = e.as_ref();
    }
    let Expr::Cast {
        expr: cast_inner,
        dtype,
        ..
    } = top
    else {
        return None;
    };
    // Use PySpark-style agg name (e.g. "avg(value)") when cast wraps an aggregation; otherwise expr_output_name.
    let cast_inner = match cast_inner.as_ref() {
        Expr::AnonymousFunction { input, fmt_str, .. }
            if matches!(fmt_str.as_str(), "cast_integer" | "try_cast_integer") =>
        {
            input.first()?
        }
        inner => inner,
    };
    let inner_name = parse_pivot_agg_expr(cast_inner)
        .map(|(alias, _, _)| alias)
        .unwrap_or_else(|| {
            polars_plan::utils::expr_output_name(cast_inner)
                .map(|s| s.to_string())
                .unwrap_or_else(|_| "?".to_string())
        });
    let type_str = match dtype.as_literal() {
        Some(DataType::String) => "STRING",
        Some(DataType::Int32) => "INT",
        Some(DataType::Int64) => "LONG",
        Some(DataType::Float32) => "FLOAT",
        Some(DataType::Float64) => "DOUBLE",
        Some(DataType::Boolean) => "BOOLEAN",
        _ => return None,
    };
    let cast_name = format!("CAST({inner_name} AS {type_str})");
    Some((cast_name, inner_name))
}

/// Disambiguate duplicate output names in aggregation expressions (PySpark parity: issue #368).
/// When multiple aggs produce the same name (e.g. sum("value"), avg("value") both "value"),
/// suffix with _1, _2, ... so Polars does not error.
/// For Cast expressions without a user alias, use PySpark-style name "CAST(agg(col) AS TYPE)" (issue #1255).
/// When the user set an explicit alias (e.g. .alias("TotalScore")), keep it (never overwrite).
pub(crate) fn disambiguate_agg_output_names(aggregations: Vec<Expr>) -> Vec<Expr> {
    let mut name_count: HashMap<String, u32> = HashMap::new();
    aggregations
        .into_iter()
        .map(|e| {
            // If top-level is Alias(_, name), use it unless it's the default (same as Cast inner);
            // then use CAST name for parity tests (issue #1255). User alias like "TotalScore" is preserved (#332).
            let (base_name, used_cast_name): (String, bool) = if let Expr::Alias(_, name) = &e {
                let user_name = name.to_string();
                match pyspark_style_cast_agg_name(&e) {
                    Some((cast_name, inner_name)) if user_name == inner_name => (cast_name, true),
                    _ => (user_name, false),
                }
            } else {
                let current_name = polars_plan::utils::expr_output_name(&e)
                    .map(|s| s.to_string())
                    .unwrap_or_else(|_| "_".to_string());
                match pyspark_style_cast_agg_name(&e) {
                    Some((cast_name, inner_name)) => {
                        if current_name == inner_name {
                            (cast_name, true)
                        } else {
                            (current_name, false)
                        }
                    }
                    None => (current_name, false),
                }
            };
            let count = name_count.entry(base_name.clone()).or_insert(0);
            *count += 1;
            let final_name = if *count == 1 {
                base_name.clone()
            } else {
                format!("{}_{}", base_name, *count - 1)
            };
            let needs_alias = used_cast_name || *count > 1;
            if needs_alias {
                e.alias(final_name.as_str())
            } else {
                e
            }
        })
        .collect()
}

/// GroupedData - represents a DataFrame grouped by certain columns.
/// Similar to PySpark's GroupedData. Holds LazyGroupBy for lazy agg.
pub struct GroupedData {
    pub(crate) lf: LazyFrame,
    pub(crate) lazy_grouped: LazyGroupBy,
    pub(crate) grouping_cols: Vec<String>,
    pub(crate) case_sensitive: bool,
}

impl GroupedData {
    /// Resolve aggregation column name against LazyFrame schema (case-sensitive or -insensitive).
    /// Grouping output names (e.g. from groupBy(col("Name").alias("Key"))) are valid even when not in the input schema.
    fn resolve_column(&self, name: &str) -> Result<String, PolarsError> {
        let schema = self.lf.clone().collect_schema()?;
        resolve_column_with_schema_df(
            name,
            &schema,
            self.case_sensitive,
            Some(&self.grouping_cols),
        )
    }

    /// Same as resolve_column but uses a pre-collected schema to avoid repeated collect_schema() calls (performance).
    fn resolve_column_with_schema(
        &self,
        name: &str,
        schema: &Schema,
    ) -> Result<String, PolarsError> {
        resolve_column_with_schema_df(name, schema, self.case_sensitive, Some(&self.grouping_cols))
    }

    /// Resolve column names in an expression against the grouped schema (case-sensitive or -insensitive).
    /// Mirrors DataFrame::resolve_expr_column_names for agg expressions.
    /// Kept for callers that do not have a pre-collected schema; agg() uses _with_schema for performance.
    #[allow(dead_code)]
    fn resolve_expr_column_names(&self, expr: Expr) -> Result<Expr, PolarsError> {
        let schema = self.lf.clone().collect_schema()?;
        self.resolve_expr_column_names_with_schema(expr, &schema)
    }

    /// Same as resolve_expr_column_names but uses a pre-collected schema (avoids repeated collect_schema in agg).
    fn resolve_expr_column_names_with_schema(
        &self,
        expr: Expr,
        schema: &Schema,
    ) -> Result<Expr, PolarsError> {
        use std::collections::HashSet;
        let mut alias_output_names: HashSet<String> = HashSet::new();
        let _ = expr.clone().try_map_expr(|e| {
            if let Expr::Alias(_, name) = &e {
                alias_output_names.insert(name.as_str().to_string());
            }
            Ok(e)
        })?;
        let gd = self;
        let resolution_schema = schema.clone();
        expr.try_map_expr(move |e| {
            if let Expr::Column(name) = &e {
                let name_str = name.as_str();
                if alias_output_names.contains(name_str) {
                    return Ok(e);
                }
                if name_str.is_empty() {
                    return Ok(e);
                }
                if name_str.contains('.') {
                    let parts: Vec<&str> = name_str.split('.').collect();
                    let first = parts[0];
                    let rest = &parts[1..];
                    if rest.is_empty() {
                        return Err(PolarsError::ColumnNotFound(
                            format!(
                                "cannot resolve: Column '{}': trailing dot not allowed",
                                name_str
                            )
                            .into(),
                        ));
                    }
                    let resolved = gd.resolve_column_with_schema(first, &resolution_schema)?;
                    let mut expr = col(PlSmallStr::from(resolved.as_str()));
                    for field in rest {
                        expr = expr.struct_().field_by_name(field);
                    }
                    return Ok(expr);
                }
                let resolved = gd.resolve_column_with_schema(name_str, &resolution_schema)?;
                return Ok(Expr::Column(PlSmallStr::from(resolved.as_str())));
            }
            Ok(e)
        })
    }

    /// Count rows in each group
    pub fn count(&self) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        // PySpark parity: groupBy(...).count() returns BIGINT (i64), not int.
        let agg_expr = vec![len().cast(DataType::Int64).alias("count")];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Sum a column in each group
    pub fn sum(&self, column: &str) -> Result<DataFrame, PolarsError> {
        let c = self.resolve_column(column)?;
        let schema = self.lf.clone().collect_schema()?;
        let expr = crate::functions::sum(&Column::new(c)).into_expr();
        let expr = crate::functions::bind_runtime_config(expr, &schema)?;
        let agg_expr = vec![expr.alias(format!("sum({column})"))];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Average (mean) of one or more columns in each group (PySpark: df.groupBy("x").avg("a", "b")).
    pub fn avg(&self, columns: &[&str]) -> Result<DataFrame, PolarsError> {
        if columns.is_empty() {
            return Err(PolarsError::ComputeError(
                "avg requires at least one column".into(),
            ));
        }
        let schema = self.lf.clone().collect_schema()?;
        let agg_expr: Vec<Expr> = columns
            .iter()
            .map(|c| {
                let resolved = self.resolve_column(c)?;
                let expr = crate::functions::avg(&Column::new(resolved)).into_expr();
                let expr = crate::functions::bind_runtime_config(expr, &schema)?;
                Ok(expr.alias(format!("avg({c})")))
            })
            .collect::<Result<Vec<_>, PolarsError>>()?;
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Minimum value of a column in each group
    pub fn min(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![col(c.as_str()).min().alias(format!("min({column})"))];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Maximum value of a column in each group
    pub fn max(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![col(c.as_str()).max().alias(format!("max({column})"))];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// First value of a column in each group (order not guaranteed unless explicitly sorted).
    pub fn first(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![col(c.as_str()).first().alias(format!("first({column})"))];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Last value of a column in each group (order not guaranteed unless explicitly sorted).
    pub fn last(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![col(c.as_str()).last().alias(format!("last({column})"))];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Approximate count of distinct values in each group (uses n_unique; same as count_distinct for exact).
    pub fn approx_count_distinct(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::{DataType, col};
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .n_unique()
                .cast(DataType::Int64)
                .alias(format!("approx_count_distinct({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Any value from the group (PySpark any_value). Uses first value.
    pub fn any_value(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .first()
                .alias(format!("any_value({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Boolean AND across group (PySpark bool_and / every).
    pub fn bool_and(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .all(true)
                .alias(format!("bool_and({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Boolean OR across group (PySpark bool_or / some).
    pub fn bool_or(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .any(true)
                .alias(format!("bool_or({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Product of column values in each group (PySpark product).
    pub fn product(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .product()
                .alias(format!("product({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Collect column values into list per group (PySpark collect_list).
    pub fn collect_list(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .implode()
                .alias(format!("collect_list({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Collect distinct column values into list per group (PySpark collect_set).
    pub fn collect_set(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .unique()
                .implode()
                .alias(format!("collect_set({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Count rows where condition column is true (PySpark count_if).
    pub fn count_if(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .cast(DataType::Int64)
                .sum()
                .alias(format!("count_if({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Percentile of column (PySpark percentile). p in 0.0..=1.0.
    pub fn percentile(&self, column: &str, p: f64) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .quantile(lit(p), QuantileMethod::Linear)
                .alias(format!("percentile({column}, {p})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Value of value_col where ord_col is maximum (PySpark max_by).
    pub fn max_by(&self, value_col: &str, ord_col: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let vc = self.resolve_column(value_col)?;
        let oc = self.resolve_column(ord_col)?;
        let st = as_struct(vec![
            col(oc.as_str()).alias("_ord"),
            col(vc.as_str()).alias("_val"),
        ]);
        let agg_expr = vec![
            st.sort(SortOptions::default().with_order_descending(true))
                .first()
                .struct_()
                .field_by_name("_val")
                .alias(format!("max_by({value_col}, {ord_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Value of value_col where ord_col is minimum (PySpark min_by).
    pub fn min_by(&self, value_col: &str, ord_col: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let vc = self.resolve_column(value_col)?;
        let oc = self.resolve_column(ord_col)?;
        let st = as_struct(vec![
            col(oc.as_str()).alias("_ord"),
            col(vc.as_str()).alias("_val"),
        ]);
        let agg_expr = vec![
            st.sort(SortOptions::default())
                .first()
                .struct_()
                .field_by_name("_val")
                .alias(format!("min_by({value_col}, {ord_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Population covariance between two columns in each group (PySpark covar_pop).
    pub fn covar_pop(&self, col1: &str, col2: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::DataType;
        let c1_res = self.resolve_column(col1)?;
        let c2_res = self.resolve_column(col2)?;
        let c1 = col(c1_res.as_str()).cast(DataType::Float64);
        let c2 = col(c2_res.as_str()).cast(DataType::Float64);
        let n = len().cast(DataType::Float64);
        let sum_ab = (c1.clone() * c2.clone()).sum();
        let sum_a = col(c1_res.as_str()).sum().cast(DataType::Float64);
        let sum_b = col(c2_res.as_str()).sum().cast(DataType::Float64);
        let cov = (sum_ab - sum_a * sum_b / n.clone()) / n;
        let agg_expr = vec![cov.alias(format!("covar_pop({col1}, {col2})"))];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Sample covariance between two columns in each group (PySpark covar_samp). ddof=1.
    pub fn covar_samp(&self, col1: &str, col2: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::DataType;
        let c1_res = self.resolve_column(col1)?;
        let c2_res = self.resolve_column(col2)?;
        let c1 = col(c1_res.as_str()).cast(DataType::Float64);
        let c2 = col(c2_res.as_str()).cast(DataType::Float64);
        let n = len().cast(DataType::Float64);
        let sum_ab = (c1.clone() * c2.clone()).sum();
        let sum_a = col(c1_res.as_str()).sum().cast(DataType::Float64);
        let sum_b = col(c2_res.as_str()).sum().cast(DataType::Float64);
        let cov = when(len().gt(lit(1)))
            .then((sum_ab - sum_a * sum_b / n.clone()) / (len() - lit(1)).cast(DataType::Float64))
            .otherwise(lit(f64::NAN));
        let agg_expr = vec![cov.alias(format!("covar_samp({col1}, {col2})"))];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Pearson correlation between two columns in each group (PySpark corr).
    pub fn corr(&self, col1: &str, col2: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::DataType;
        let c1_res = self.resolve_column(col1)?;
        let c2_res = self.resolve_column(col2)?;
        let c1 = col(c1_res.as_str()).cast(DataType::Float64);
        let c2 = col(c2_res.as_str()).cast(DataType::Float64);
        let n = len().cast(DataType::Float64);
        let n1 = (len() - lit(1)).cast(DataType::Float64);
        let sum_ab = (c1.clone() * c2.clone()).sum();
        let sum_a = col(c1_res.as_str()).sum().cast(DataType::Float64);
        let sum_b = col(c2_res.as_str()).sum().cast(DataType::Float64);
        let sum_a2 = (c1.clone() * c1).sum();
        let sum_b2 = (c2.clone() * c2).sum();
        let cov_samp = (sum_ab - sum_a.clone() * sum_b.clone() / n.clone()) / n1.clone();
        let var_a = (sum_a2 - sum_a.clone() * sum_a / n.clone()) / n1.clone();
        let var_b = (sum_b2 - sum_b.clone() * sum_b / n.clone()) / n1.clone();
        let std_a = var_a.sqrt();
        let std_b = var_b.sqrt();
        let corr_expr = when(len().gt(lit(1)))
            .then(cov_samp / (std_a * std_b))
            .otherwise(lit(f64::NAN));
        let agg_expr = vec![corr_expr.alias(format!("corr({col1}, {col2})"))];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Regression count of (y, x) pairs where both non-null (PySpark regr_count).
    pub fn regr_count(&self, y_col: &str, x_col: &str) -> Result<DataFrame, PolarsError> {
        let yc = self.resolve_column(y_col)?;
        let xc = self.resolve_column(x_col)?;
        let agg_expr = vec![
            crate::functions::regr_count_expr(yc.as_str(), xc.as_str())
                .alias(format!("regr_count({y_col}, {x_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Regression average of x (PySpark regr_avgx).
    pub fn regr_avgx(&self, y_col: &str, x_col: &str) -> Result<DataFrame, PolarsError> {
        let yc = self.resolve_column(y_col)?;
        let xc = self.resolve_column(x_col)?;
        let agg_expr = vec![
            crate::functions::regr_avgx_expr(yc.as_str(), xc.as_str())
                .alias(format!("regr_avgx({y_col}, {x_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Regression average of y (PySpark regr_avgy).
    pub fn regr_avgy(&self, y_col: &str, x_col: &str) -> Result<DataFrame, PolarsError> {
        let yc = self.resolve_column(y_col)?;
        let xc = self.resolve_column(x_col)?;
        let agg_expr = vec![
            crate::functions::regr_avgy_expr(yc.as_str(), xc.as_str())
                .alias(format!("regr_avgy({y_col}, {x_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Regression slope (PySpark regr_slope).
    pub fn regr_slope(&self, y_col: &str, x_col: &str) -> Result<DataFrame, PolarsError> {
        let yc = self.resolve_column(y_col)?;
        let xc = self.resolve_column(x_col)?;
        let agg_expr = vec![
            crate::functions::regr_slope_expr(yc.as_str(), xc.as_str())
                .alias(format!("regr_slope({y_col}, {x_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Regression intercept (PySpark regr_intercept).
    pub fn regr_intercept(&self, y_col: &str, x_col: &str) -> Result<DataFrame, PolarsError> {
        let yc = self.resolve_column(y_col)?;
        let xc = self.resolve_column(x_col)?;
        let agg_expr = vec![
            crate::functions::regr_intercept_expr(yc.as_str(), xc.as_str())
                .alias(format!("regr_intercept({y_col}, {x_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Regression R-squared (PySpark regr_r2).
    pub fn regr_r2(&self, y_col: &str, x_col: &str) -> Result<DataFrame, PolarsError> {
        let yc = self.resolve_column(y_col)?;
        let xc = self.resolve_column(x_col)?;
        let agg_expr = vec![
            crate::functions::regr_r2_expr(yc.as_str(), xc.as_str())
                .alias(format!("regr_r2({y_col}, {x_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Regression sum (x - avg_x)^2 (PySpark regr_sxx).
    pub fn regr_sxx(&self, y_col: &str, x_col: &str) -> Result<DataFrame, PolarsError> {
        let yc = self.resolve_column(y_col)?;
        let xc = self.resolve_column(x_col)?;
        let agg_expr = vec![
            crate::functions::regr_sxx_expr(yc.as_str(), xc.as_str())
                .alias(format!("regr_sxx({y_col}, {x_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Regression sum (y - avg_y)^2 (PySpark regr_syy).
    pub fn regr_syy(&self, y_col: &str, x_col: &str) -> Result<DataFrame, PolarsError> {
        let yc = self.resolve_column(y_col)?;
        let xc = self.resolve_column(x_col)?;
        let agg_expr = vec![
            crate::functions::regr_syy_expr(yc.as_str(), xc.as_str())
                .alias(format!("regr_syy({y_col}, {x_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Regression sum (x - avg_x)(y - avg_y) (PySpark regr_sxy).
    pub fn regr_sxy(&self, y_col: &str, x_col: &str) -> Result<DataFrame, PolarsError> {
        let yc = self.resolve_column(y_col)?;
        let xc = self.resolve_column(x_col)?;
        let agg_expr = vec![
            crate::functions::regr_sxy_expr(yc.as_str(), xc.as_str())
                .alias(format!("regr_sxy({y_col}, {x_col})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Kurtosis of a column in each group (PySpark kurtosis). Fisher definition, bias=true.
    pub fn kurtosis(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .cast(DataType::Float64)
                .kurtosis(true, true)
                .alias(format!("kurtosis({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Skewness of a column in each group (PySpark skewness). bias=true.
    pub fn skewness(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let c = self.resolve_column(column)?;
        let agg_expr = vec![
            col(c.as_str())
                .cast(DataType::Float64)
                .skew(true)
                .alias(format!("skewness({column})")),
        ];
        let lf = self.lazy_grouped.clone().agg(agg_expr);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Apply multiple aggregations at once (generic agg method).
    /// Duplicate output names are disambiguated with _1, _2, ... (PySpark parity, issue #368).
    /// Column names in expressions are resolved case-insensitively when spark.sql.caseSensitive is false.
    pub fn agg(&self, aggregations: Vec<Expr>) -> Result<DataFrame, PolarsError> {
        let schema = self.lf.clone().collect_schema()?;
        let df = super::DataFrame::from_lazy_with_options(self.lf.clone(), self.case_sensitive);
        let resolved: Vec<Expr> = aggregations
            .into_iter()
            .map(|e| {
                let resolved = self.resolve_expr_column_names_with_schema(e, &schema)?;
                df.coerce_string_numeric_comparisons(resolved)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let disambiguated = disambiguate_agg_output_names(resolved);
        // Derive PySpark output names before rebinding runtime-sensitive aggregate
        // expressions (integer SUM, for example, expands into a conditional expression).
        let disambiguated = disambiguated
            .into_iter()
            .map(|expr| crate::functions::bind_runtime_config(expr, &schema))
            .collect::<Result<Vec<_>, _>>()?;
        use polars::prelude::*;
        let mut lf = self.lazy_grouped.clone().agg(disambiguated);
        // PySpark parity: groupBy().agg() results are ordered by grouping columns (lexicographic).
        if !self.grouping_cols.is_empty() {
            let sort_exprs: Vec<Expr> =
                self.grouping_cols.iter().map(|g| col(g.as_str())).collect();
            let descending = vec![false; sort_exprs.len()];
            let nulls_last = vec![false; sort_exprs.len()];
            let opts = SortMultipleOptions::new()
                .with_order_descending_multi(descending)
                .with_nulls_last_multi(nulls_last);
            lf = lf.sort_by_exprs(sort_exprs, opts);
        }
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Apply multiple aggregations expressed as robin-sparkless Columns.
    /// This is a convenience for downstream bindings that work purely with
    /// `Column` instead of `polars::Expr`, and wraps the generic `agg` API.
    pub fn agg_columns(&self, aggregations: Vec<Column>) -> Result<DataFrame, PolarsError> {
        let exprs: Vec<Expr> = aggregations.into_iter().map(|c| c.into_expr()).collect();
        self.agg(exprs)
    }

    /// Get grouping columns
    pub fn grouping_columns(&self) -> &[String] {
        &self.grouping_cols
    }

    /// Input DataFrame before grouping (for expr() column resolution in agg).
    pub fn input_dataframe(&self) -> DataFrame {
        super::DataFrame::from_lazy_with_options(self.lf.clone(), self.case_sensitive)
    }

    /// Pivot a column for pivot-table aggregation (PySpark: groupBy(...).pivot(pivot_col).sum(value_col)).
    /// Returns PivotedGroupedData; call .sum(column), .avg(column), etc. to run the aggregation.
    pub fn pivot(&self, pivot_col: &str, values: Option<Vec<String>>) -> PivotedGroupedData {
        PivotedGroupedData {
            lf: self.lf.clone(),
            grouping_cols: self.grouping_cols.clone(),
            pivot_col: pivot_col.to_string(),
            values,
            case_sensitive: self.case_sensitive,
        }
    }
}

/// Result of GroupedData.pivot(pivot_col); has .sum(), .avg(), etc. (PySpark pivot table).
pub struct PivotedGroupedData {
    pub(crate) lf: LazyFrame,
    pub(crate) grouping_cols: Vec<String>,
    pub(crate) pivot_col: String,
    pub(crate) values: Option<Vec<String>>,
    pub(crate) case_sensitive: bool,
}

/// Extract column name from an expr that may be Column(name), Cast(Column, _), or nested (e.g. Function for unique().implode()).
fn pivot_agg_input_column_name(input_expr: &Expr) -> Option<String> {
    match input_expr {
        Expr::Column(name) => Some(name.as_str().to_string()),
        Expr::Cast { expr: inner, .. } => pivot_agg_input_column_name(inner.as_ref()),
        Expr::Function { input, .. } => {
            let first = input.first()?;
            pivot_agg_input_column_name(first)
        }
        Expr::AnonymousFunction { input, .. } => {
            let first = input.first()?;
            pivot_agg_input_column_name(first)
        }
        _ => None,
    }
}

/// Parsed pivot aggregation: column-based agg or bare literal (PySpark: pivot().agg(F.lit(1))).
enum PivotAggParsed {
    ColumnAgg {
        alias: String,
        agg_kind: &'static str,
        value_col: String,
    },
    Literal {
        alias: String,
        literal: Expr,
    },
}

/// Parse pivot agg expr including literals (issue #1643).
fn parse_pivot_agg_spec(expr: &Expr) -> Option<PivotAggParsed> {
    if let Some((alias, agg_kind, value_col)) = parse_pivot_agg_expr(expr) {
        return Some(PivotAggParsed::ColumnAgg {
            alias,
            agg_kind,
            value_col,
        });
    }
    parse_pivot_literal_expr(expr)
        .map(|(alias, literal)| PivotAggParsed::Literal { alias, literal })
}

/// Alias(Literal) or Literal -> (alias, literal expr).
fn parse_pivot_literal_expr(expr: &Expr) -> Option<(String, Expr)> {
    let mut inner = expr;
    let mut alias_opt: Option<String> = None;
    while let Expr::Alias(e, name) = inner {
        alias_opt = Some(name.as_str().to_string());
        inner = e.as_ref();
    }
    let inner = match inner {
        Expr::Cast { expr: e, .. } => e.as_ref(),
        other => other,
    };
    if let Expr::Literal(_) = inner {
        let alias = alias_opt.unwrap_or_else(|| "literal".to_string());
        return Some((alias, inner.clone()));
    }
    None
}

/// Apply agg kind to a per-row filtered value expression (multi-agg pivot path).
fn pivot_filtered_agg_expr(expr: Expr, agg_kind: &str) -> Result<Expr, PolarsError> {
    Ok(match agg_kind {
        "sum" => pivot_sum_expr(expr),
        "try_sum" => pivot_try_sum_expr(expr),
        "avg" => pivot_avg_expr(expr),
        "try_avg" => pivot_try_avg_expr(expr),
        "min" => expr.min(),
        "max" => expr.max(),
        "first" => expr.first_non_null(),
        "last" => expr.last(),
        "count_distinct" => expr.n_unique(),
        "stddev" => expr.std(1),
        "variance" => expr.var(1),
        other => {
            return Err(PolarsError::ComputeError(
                format!("pivot.agg unsupported agg: {other}").into(),
            ));
        }
    })
}

fn pivot_sum_expr(expr: Expr) -> Expr {
    let input = Column::from_expr(expr, None);
    crate::functions::sum(&input).expr().clone()
}

fn pivot_try_sum_expr(expr: Expr) -> Expr {
    let input = Column::from_expr(expr, None);
    crate::functions::try_sum(&input).expr().clone()
}

fn pivot_avg_expr(expr: Expr) -> Expr {
    let input = Column::from_expr(expr, None);
    crate::functions::avg(&input).expr().clone()
}

fn pivot_try_avg_expr(expr: Expr) -> Expr {
    let input = Column::from_expr(expr, None);
    crate::functions::try_avg(&input).expr().clone()
}

/// Parse a simple pivot agg expr: Alias(Agg(...), alias) or bare Agg(...) or Cast(Agg(...), _) -> (alias, agg_kind, value_col).
/// Supports sum, avg, min, max, count_distinct, first, last, collect_list, stddev, variance (PySpark pivot.agg parity).
/// When no alias is present, use a default like "sum(salary)" (PySpark parity).
fn parse_pivot_agg_expr(expr: &Expr) -> Option<(String, &'static str, String)> {
    // Unwrap one or more Alias layers so we see the underlying Agg, keeping the
    // outermost alias name (PySpark: F.sum(\"v\").alias(\"total\") is often built on
    // top of a default alias like \"sum(v)\" from the underlying expression).
    let mut inner = expr;
    let mut alias_opt: Option<String> = None;
    while let Expr::Alias(e, name) = inner {
        alias_opt = Some(name.as_str().to_string());
        inner = e.as_ref();
    }
    // Unwrap Cast so we see Agg (e.g. count_distinct returns Cast(NUnique(...), Int64))
    let inner = match inner {
        Expr::Cast { expr: e, .. } => e.as_ref(),
        other => other,
    };
    let (agg_kind, input_expr) = match inner {
        // avg()/sum() and try_avg()/try_sum() use a Series map over the imploded group. The map's
        // input is still an Implode aggregate, which pivot can express as the
        // corresponding native aggregate on the original value column.
        Expr::AnonymousFunction { input, fmt_str, .. } => {
            let Expr::Agg(AggExpr::Implode(e)) = input.first()? else {
                return None;
            };
            let agg_kind = match fmt_str.as_str() {
                "sum" => "sum",
                "try_sum" => "try_sum",
                "avg" => "avg",
                "try_avg" => "try_avg",
                _ => return None,
            };
            (agg_kind, e.as_ref())
        }
        Expr::Agg(agg) => match agg {
            AggExpr::Sum(e) => ("sum", e.as_ref()),
            AggExpr::Mean(e) => ("avg", e.as_ref()),
            AggExpr::Min { input: e, .. } => ("min", e.as_ref()),
            AggExpr::Max { input: e, .. } => ("max", e.as_ref()),
            AggExpr::NUnique(e) => ("count_distinct", e.as_ref()),
            AggExpr::Count { input: e, .. } => ("count", e.as_ref()),
            AggExpr::First(e) => ("first", e.as_ref()),
            AggExpr::Last(e) => ("last", e.as_ref()),
            AggExpr::Implode(e) => {
                // collect_list is Implode(Column). collect_set is unique().implode() (alias often "collect_set").
                let kind = if alias_opt
                    .as_ref()
                    .is_some_and(|a| a.contains("collect_set"))
                {
                    "collect_set"
                } else {
                    "collect_list"
                };
                (kind, e.as_ref())
            }
            AggExpr::Std(e, _) => ("stddev", e.as_ref()),
            AggExpr::Var(e, _) => ("variance", e.as_ref()),
            _ => return None,
        },
        _ => return None,
    };
    let value_col = pivot_agg_input_column_name(input_expr)?;
    let alias = alias_opt.unwrap_or_else(|| format!("{}({})", agg_kind, value_col));
    Some((alias, agg_kind, value_col))
}

/// PySpark: pivot column names use string representation; null → "null".
fn pivot_value_to_column_name(av: polars::prelude::AnyValue<'_>) -> String {
    use polars::prelude::AnyValue;
    match av {
        AnyValue::Null => "null".to_string(),
        AnyValue::String(s) => s.to_string(),
        _ => av.to_string(),
    }
}

fn pivot_values_from_lf(lf: &LazyFrame, pivot_col: &str) -> Result<Vec<String>, PolarsError> {
    use polars::prelude::*;
    let pl_df = lf
        .clone()
        .select([col(pivot_col)])
        .unique(None, Default::default())
        .collect()?;
    let s = pl_df.column(pivot_col)?;
    let mut out = Vec::with_capacity(s.len());
    for i in 0..s.len() {
        let av = s.get(i)?;
        out.push(pivot_value_to_column_name(av));
    }
    // PySpark parity: deterministic column order when values not provided (lexicographic)
    out.sort();
    Ok(out)
}

impl PivotedGroupedData {
    fn resolve_column(&self, name: &str) -> Result<String, PolarsError> {
        let schema = self.lf.clone().collect_schema()?;
        let names: Vec<String> = schema
            .iter_names_and_dtypes()
            .map(|(n, _)| n.to_string())
            .collect();
        if self.case_sensitive {
            if names.iter().any(|n| n == name) {
                return Ok(name.to_string());
            }
        } else {
            let name_lower = name.to_lowercase();
            for n in &names {
                if n.to_lowercase() == name_lower {
                    return Ok(n.clone());
                }
            }
        }
        let available = names.join(", ");
        Err(PolarsError::ColumnNotFound(
            format!(
                "cannot resolve: column '{}' not found in pivot DataFrame. Available: [{}].",
                name, available
            )
            .into(),
        ))
    }

    fn pivot_values(&self) -> Result<Vec<String>, PolarsError> {
        if let Some(ref v) = self.values {
            return Ok(v.clone());
        }
        let resolved = self.resolve_column(&self.pivot_col)?;
        pivot_values_from_lf(&self.lf, &resolved)
    }

    fn bind_pivot_runtime_config(&self, exprs: Vec<Expr>) -> Result<Vec<Expr>, PolarsError> {
        let schema = self.lf.clone().collect_schema()?;
        exprs
            .into_iter()
            .map(|expr| crate::functions::bind_runtime_config(expr, &schema))
            .collect()
    }

    fn pivot_agg<F>(&self, value_col: &str, agg_fn: F) -> Result<DataFrame, PolarsError>
    where
        F: Fn(Expr) -> Expr,
    {
        use polars::prelude::*;
        let pivot_resolved = self.resolve_column(&self.pivot_col)?;
        let value_resolved = self.resolve_column(value_col)?;
        let pivot_vals = self.pivot_values()?;
        if pivot_vals.is_empty() {
            let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
            let lf = self.lf.clone().group_by(by).agg(vec![]);
            let pl_df = lf.collect()?;
            return Ok(super::DataFrame::from_polars_with_options(
                pl_df,
                self.case_sensitive,
            ));
        }
        let mut agg_exprs: Vec<Expr> = Vec::with_capacity(pivot_vals.len());
        use polars::prelude::DataType;
        for v in &pivot_vals {
            // PySpark: pivot_col can be any type; compare as string for column names. Null → is_null().
            let pred = if v == "null" {
                col(pivot_resolved.as_str()).is_null()
            } else {
                col(pivot_resolved.as_str())
                    .cast(DataType::String)
                    .eq(lit(v.as_str()))
            };
            let then_expr = col(value_resolved.as_str());
            let expr = when(pred).then(then_expr).otherwise(lit(NULL));
            // PySpark parity: pivot value with no matching rows → null (not 0)
            let has_any = expr
                .clone()
                .is_not_null()
                .cast(DataType::UInt32)
                .sum()
                .gt(lit(0));
            let agg_expr = when(has_any)
                .then(agg_fn(expr))
                .otherwise(lit(NULL))
                .alias(v.as_str());
            agg_exprs.push(agg_expr);
        }
        let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
        let agg_exprs = self.bind_pivot_runtime_config(agg_exprs)?;
        let lf = self.lf.clone().group_by(by).agg(agg_exprs);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        // PySpark: when values= was provided, column order follows values list (#1222).
        pl_df = reorder_pivot_columns(&pl_df, &self.grouping_cols, &pivot_vals)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Pivot with a constant literal per pivot column (PySpark: groupBy(...).pivot(...).agg(F.lit(1))).
    fn pivot_literal(&self, literal: Expr) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let pivot_resolved = self.resolve_column(&self.pivot_col)?;
        let pivot_vals = self.pivot_values()?;
        if pivot_vals.is_empty() {
            let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
            let lf = self.lf.clone().group_by(by).agg(vec![]);
            let pl_df = lf.collect()?;
            return Ok(super::DataFrame::from_polars_with_options(
                pl_df,
                self.case_sensitive,
            ));
        }
        let mut agg_exprs: Vec<Expr> = Vec::with_capacity(pivot_vals.len());
        use polars::prelude::DataType;
        for v in &pivot_vals {
            let pred = if v == "null" {
                col(pivot_resolved.as_str()).is_null()
            } else {
                col(pivot_resolved.as_str())
                    .cast(DataType::String)
                    .eq(lit(v.as_str()))
            };
            let row_expr = when(pred).then(literal.clone()).otherwise(lit(NULL));
            let has_any = row_expr
                .clone()
                .is_not_null()
                .cast(DataType::UInt32)
                .sum()
                .gt(lit(0));
            let agg_expr = when(has_any)
                .then(row_expr.max())
                .otherwise(lit(NULL))
                .alias(v.as_str());
            agg_exprs.push(agg_expr);
        }
        let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
        let lf = self.lf.clone().group_by(by).agg(agg_exprs);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        pl_df = reorder_pivot_columns(&pl_df, &self.grouping_cols, &pivot_vals)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Pivot then sum (PySpark: groupBy(...).pivot(...).sum(column)).
    pub fn sum(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        self.pivot_agg(value_col, pivot_sum_expr)
    }

    /// Pivot then mean (PySpark: groupBy(...).pivot(...).avg(column)).
    pub fn avg(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        self.pivot_agg(value_col, pivot_avg_expr)
    }

    /// Pivot then min (PySpark: groupBy(...).pivot(...).min(column)).
    pub fn min(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        self.pivot_agg(value_col, polars::prelude::Expr::min)
    }

    /// Pivot then max (PySpark: groupBy(...).pivot(...).max(column)).
    pub fn max(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        self.pivot_agg(value_col, polars::prelude::Expr::max)
    }

    /// Pivot then count (PySpark: groupBy(...).pivot(...).count()). Counts rows per group per pivot value.
    pub fn count(&self) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let pivot_vals = self.pivot_values()?;
        if pivot_vals.is_empty() {
            let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
            let lf = self.lf.clone().group_by(by).agg(vec![]);
            let pl_df = lf.collect()?;
            return Ok(super::DataFrame::from_polars_with_options(
                pl_df,
                self.case_sensitive,
            ));
        }
        let mut agg_exprs: Vec<Expr> = Vec::with_capacity(pivot_vals.len());
        use polars::prelude::DataType;
        let pivot_resolved = self.resolve_column(&self.pivot_col)?;
        for v in &pivot_vals {
            let pred = if v == "null" {
                col(pivot_resolved.as_str()).is_null()
            } else {
                col(pivot_resolved.as_str())
                    .cast(DataType::String)
                    .eq(lit(v.as_str()))
            };
            let expr = when(pred).then(lit(1)).otherwise(lit(NULL));
            let has_any = expr
                .clone()
                .is_not_null()
                .cast(DataType::UInt32)
                .sum()
                .gt(lit(0));
            let agg_expr = when(has_any)
                .then(expr.sum())
                .otherwise(lit(NULL))
                .alias(v.as_str());
            agg_exprs.push(agg_expr);
        }
        let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
        let lf = self.lf.clone().group_by(by).agg(agg_exprs);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        pl_df = reorder_pivot_columns(&pl_df, &self.grouping_cols, &pivot_vals)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Internal: pivot then count distinct (not in PySpark pivot API; use .agg(F.count_distinct(...))).
    pub fn _count_distinct(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        self.pivot_agg(value_col, Expr::n_unique)
    }

    /// Internal: pivot then first (not in PySpark pivot API).
    pub fn _first(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        self.pivot_agg(value_col, |e| e.first_non_null())
    }

    /// Internal: pivot then last (not in PySpark pivot API).
    pub fn _last(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        self.pivot_agg(value_col, Expr::last)
    }

    /// Internal: pivot then stddev (not in PySpark pivot API). Sample std (ddof=1).
    pub fn _stddev(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        self.pivot_agg(value_col, |e| e.std(1))
    }

    /// Internal: pivot then variance (not in PySpark pivot API). Sample var (ddof=1).
    pub fn _variance(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        self.pivot_agg(value_col, |e| e.var(1))
    }

    /// Pivot then mean (PySpark: groupBy(...).pivot(...).mean(column)). Alias for avg.
    pub fn mean(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        self.avg(value_col)
    }

    /// Pivot with multiple aggregations (PySpark: groupBy(...).pivot(...).agg(F.sum("v").alias("total"), ...)).
    /// Each expr must be Alias(Agg(Sum/Mean/Min/Max(Column(name))), alias) or a literal. With one expr: column named by alias or pivot columns; with multiple: columns {pivot_val}_{alias}.
    pub fn agg(&self, exprs: Vec<Expr>) -> Result<DataFrame, PolarsError> {
        let mut parsed = Vec::with_capacity(exprs.len());
        for e in &exprs {
            match parse_pivot_agg_spec(e) {
                Some(t) => parsed.push(t),
                None => {
                    return Err(PolarsError::ComputeError(
                        "pivot.agg expects expressions like F.sum(\"col\").alias(\"name\"); got unsupported expr"
                            .to_string()
                            .into(),
                    ));
                }
            }
        }
        let pivot_resolved = self.resolve_column(&self.pivot_col)?;
        let pivot_vals = self.pivot_values()?;

        // PySpark: single expression → pivot columns (A, B) when agg is per-pivot; or one column when sum/avg/min/max with alias.
        if parsed.len() == 1 {
            match &parsed[0] {
                PivotAggParsed::Literal { literal, .. } => {
                    return self.pivot_literal(literal.clone());
                }
                PivotAggParsed::ColumnAgg {
                    alias,
                    agg_kind,
                    value_col,
                } => {
                    match *agg_kind {
                        "count_distinct" => return self._count_distinct(value_col),
                        "first" => return self._first(value_col),
                        "last" => return self._last(value_col),
                        "collect_list" => return self._collect_list(value_col),
                        "collect_set" => return self._collect_set(value_col),
                        "stddev" => return self._stddev(value_col),
                        "variance" => return self._variance(value_col),
                        _ => {}
                    }
                    // sum, avg, min, max: one column named by alias (no pivot split)
                    let value_resolved = self.resolve_column(value_col)?;
                    let col_expr = col(value_resolved.as_str());
                    let agg_expr = match *agg_kind {
                        "sum" => pivot_sum_expr(col_expr).alias(alias.as_str()),
                        "try_sum" => pivot_try_sum_expr(col_expr).alias(alias.as_str()),
                        "avg" => pivot_avg_expr(col_expr).alias(alias.as_str()),
                        "try_avg" => pivot_try_avg_expr(col_expr).alias(alias.as_str()),
                        "min" => col_expr.min().alias(alias.as_str()),
                        "max" => col_expr.max().alias(alias.as_str()),
                        other => {
                            return Err(PolarsError::ComputeError(
                                format!("pivot.agg unsupported agg: {other}").into(),
                            ));
                        }
                    };
                    let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
                    let agg_expr = self
                        .bind_pivot_runtime_config(vec![agg_expr])?
                        .pop()
                        .expect("one pivot aggregation expression");
                    let lf = self.lf.clone().group_by(by).agg(vec![agg_expr]);
                    let mut pl_df = lf.collect()?;
                    pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
                    return Ok(super::DataFrame::from_polars_with_options(
                        pl_df,
                        self.case_sensitive,
                    ));
                }
            }
        }

        if pivot_vals.is_empty() {
            let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
            let lf = self.lf.clone().group_by(by).agg(vec![]);
            let pl_df = lf.collect()?;
            return Ok(super::DataFrame::from_polars_with_options(
                pl_df,
                self.case_sensitive,
            ));
        }
        let mut agg_exprs: Vec<Expr> = Vec::with_capacity(pivot_vals.len() * parsed.len());
        use polars::prelude::DataType;
        for v in &pivot_vals {
            let pred = if v == "null" {
                col(pivot_resolved.as_str()).is_null()
            } else {
                col(pivot_resolved.as_str())
                    .cast(DataType::String)
                    .eq(lit(v.as_str()))
            };
            for spec in &parsed {
                match spec {
                    PivotAggParsed::Literal { alias, literal } => {
                        let row_expr = when(pred.clone())
                            .then(literal.clone())
                            .otherwise(lit(NULL));
                        let has_any = row_expr
                            .clone()
                            .is_not_null()
                            .cast(DataType::UInt32)
                            .sum()
                            .gt(lit(0));
                        let aggregated = row_expr.max();
                        let agg_expr = when(has_any)
                            .then(aggregated)
                            .otherwise(lit(NULL))
                            .alias(format!("{}_{}", v, alias));
                        agg_exprs.push(agg_expr);
                    }
                    PivotAggParsed::ColumnAgg {
                        alias,
                        agg_kind,
                        value_col,
                    } => {
                        let value_resolved = self.resolve_column(value_col)?;
                        let then_expr = col(value_resolved.as_str());
                        let expr = when(pred.clone()).then(then_expr).otherwise(lit(NULL));
                        let has_any = expr
                            .clone()
                            .is_not_null()
                            .cast(DataType::UInt32)
                            .sum()
                            .gt(lit(0));
                        let aggregated = pivot_filtered_agg_expr(expr, agg_kind)?;
                        let agg_expr = when(has_any)
                            .then(aggregated)
                            .otherwise(lit(NULL))
                            .alias(format!("{}_{}", v, alias));
                        agg_exprs.push(agg_expr);
                    }
                }
            }
        }
        let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
        let agg_exprs = self.bind_pivot_runtime_config(agg_exprs)?;
        let lf = self.lf.clone().group_by(by).agg(agg_exprs);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Internal: pivot then collect_list (not in PySpark pivot API; use .agg(F.collect_list(...))).
    pub fn _collect_list(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let pivot_resolved = self.resolve_column(&self.pivot_col)?;
        let value_resolved = self.resolve_column(value_col)?;
        let pivot_vals = self.pivot_values()?;
        if pivot_vals.is_empty() {
            let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
            let lf = self.lf.clone().group_by(by).agg(vec![]);
            let pl_df = lf.collect()?;
            return Ok(super::DataFrame::from_polars_with_options(
                pl_df,
                self.case_sensitive,
            ));
        }
        let mut agg_exprs: Vec<Expr> = Vec::with_capacity(pivot_vals.len());
        use polars::prelude::DataType;
        for v in &pivot_vals {
            let pred = if v == "null" {
                col(pivot_resolved.as_str()).is_null()
            } else {
                col(pivot_resolved.as_str())
                    .cast(DataType::String)
                    .eq(lit(v.as_str()))
            };
            // PySpark: no matching rows → null (not empty list)
            let filtered = col(value_resolved.as_str()).filter(pred.clone());
            let has_any = filtered.clone().count().gt(lit(0));
            let agg_expr = when(has_any)
                .then(filtered.implode())
                .otherwise(lit(NULL))
                .alias(v.as_str());
            agg_exprs.push(agg_expr);
        }
        let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
        let lf = self.lf.clone().group_by(by).agg(agg_exprs);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }

    /// Internal: pivot then collect_set (not in PySpark pivot API; use .agg(F.collect_set(...))).
    pub fn _collect_set(&self, value_col: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let pivot_resolved = self.resolve_column(&self.pivot_col)?;
        let value_resolved = self.resolve_column(value_col)?;
        let pivot_vals = self.pivot_values()?;
        if pivot_vals.is_empty() {
            let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
            let lf = self.lf.clone().group_by(by).agg(vec![]);
            let pl_df = lf.collect()?;
            return Ok(super::DataFrame::from_polars_with_options(
                pl_df,
                self.case_sensitive,
            ));
        }
        let mut agg_exprs: Vec<Expr> = Vec::with_capacity(pivot_vals.len());
        use polars::prelude::DataType;
        for v in &pivot_vals {
            let pred = if v == "null" {
                col(pivot_resolved.as_str()).is_null()
            } else {
                col(pivot_resolved.as_str())
                    .cast(DataType::String)
                    .eq(lit(v.as_str()))
            };
            // PySpark: no matching rows → null (not empty list)
            let filtered = col(value_resolved.as_str()).filter(pred.clone());
            let has_any = filtered.clone().count().gt(lit(0));
            let agg_expr = when(has_any)
                .then(filtered.unique().implode())
                .otherwise(lit(NULL))
                .alias(v.as_str());
            agg_exprs.push(agg_expr);
        }
        let by: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
        let lf = self.lf.clone().group_by(by).agg(agg_exprs);
        let mut pl_df = lf.collect()?;
        pl_df = reorder_groupby_columns(&mut pl_df, &self.grouping_cols)?;
        Ok(super::DataFrame::from_polars_with_options(
            pl_df,
            self.case_sensitive,
        ))
    }
}

/// Cube/rollup: multiple grouping sets then union (PySpark cube / rollup).
pub struct CubeRollupData {
    pub(super) lf: LazyFrame,
    pub(super) grouping_cols: Vec<String>,
    pub(super) case_sensitive: bool,
    pub(super) is_cube: bool,
}

impl CubeRollupData {
    /// Input DataFrame before cube/rollup (for expr() column resolution in agg).
    pub fn input_dataframe(&self) -> DataFrame {
        super::DataFrame::from_lazy_with_options(self.lf.clone(), self.case_sensitive)
    }

    /// Count rows per grouping set (PySpark cube/rollup .count()).
    pub fn count(&self) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        // PySpark parity: count is BIGINT (i64).
        self.agg(vec![len().cast(DataType::Int64).alias("count")])
    }

    /// Sum of a column per grouping set (PySpark cube/rollup .sum(col)).
    pub fn sum(&self, column: &str) -> Result<DataFrame, PolarsError> {
        self.agg(vec![
            crate::functions::sum(&Column::new(column.to_string()))
                .into_expr()
                .alias(format!("sum({column})")),
        ])
    }

    /// Average of one or more columns per grouping set (PySpark cube/rollup .avg(...)).
    pub fn avg(&self, columns: &[&str]) -> Result<DataFrame, PolarsError> {
        if columns.is_empty() {
            return Err(PolarsError::ComputeError(
                "avg requires at least one column".into(),
            ));
        }
        let agg_exprs: Vec<Expr> = columns
            .iter()
            .map(|c| {
                crate::functions::avg(&Column::new((*c).to_string()))
                    .into_expr()
                    .alias(format!("avg({c})"))
            })
            .collect();
        self.agg(agg_exprs)
    }

    /// Minimum of a column per grouping set (PySpark cube/rollup .min(col)).
    pub fn min(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        self.agg(vec![col(column).min().alias(format!("min({column})"))])
    }

    /// Maximum of a column per grouping set (PySpark cube/rollup .max(col)).
    pub fn max(&self, column: &str) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        self.agg(vec![col(column).max().alias(format!("max({column})"))])
    }

    /// Run aggregation on each grouping set and union results. Missing keys become null.
    /// Duplicate agg output names are disambiguated (issue #368).
    /// Column names in agg expressions are resolved case-insensitively when case_sensitive is false.
    pub fn agg(&self, aggregations: Vec<Expr>) -> Result<DataFrame, PolarsError> {
        use polars::prelude::*;
        let df = super::DataFrame::from_lazy_with_options(self.lf.clone(), self.case_sensitive);
        let aggregations: Vec<Expr> = aggregations
            .into_iter()
            .map(|e| df.resolve_expr_column_names(e))
            .collect::<Result<Vec<_>, _>>()?;
        let aggregations = disambiguate_agg_output_names(aggregations);
        let subsets: Vec<Vec<String>> = if self.is_cube {
            // All subsets of grouping_cols (2^n)
            let n = self.grouping_cols.len();
            (0..1 << n)
                .map(|mask| {
                    self.grouping_cols
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| (mask & (1 << i)) != 0)
                        .map(|(_, c)| c.clone())
                        .collect()
                })
                .collect()
        } else {
            // Prefixes: [all], [all-1], ..., []
            (0..=self.grouping_cols.len())
                .map(|len| self.grouping_cols[..len].to_vec())
                .collect()
        };

        let schema = self.lf.clone().collect_schema()?;
        let mut parts: Vec<PlDataFrame> = Vec::with_capacity(subsets.len());
        for subset in subsets {
            if subset.is_empty() {
                // Single row: no grouping keys, one row of aggregates over full table
                let lf = self.lf.clone().select(&aggregations);
                let mut part = lf.collect()?;
                let n = part.height();
                for gc in &self.grouping_cols {
                    let dtype = schema.get(gc).cloned().unwrap_or(DataType::Null);
                    let null_series = null_series_for_dtype(gc.as_str(), n, &dtype)?;
                    part.with_column(null_series.into())?;
                }
                // Reorder to [grouping_cols..., agg_cols]
                let mut order: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
                for name in part.get_column_names() {
                    if !self.grouping_cols.iter().any(|g| g == name) {
                        order.push(name);
                    }
                }
                part = part.select(order)?;
                parts.push(part);
            } else {
                let grouped = self
                    .lf
                    .clone()
                    .group_by(subset.iter().map(|s| col(s.as_str())).collect::<Vec<_>>());
                let mut part = grouped.agg(aggregations.clone()).collect()?;
                part = reorder_groupby_columns(&mut part, &subset)?;
                let n = part.height();
                for gc in &self.grouping_cols {
                    if subset.iter().any(|s| s == gc) {
                        continue;
                    }
                    let dtype = schema.get(gc).cloned().unwrap_or(DataType::Null);
                    let null_series = null_series_for_dtype(gc.as_str(), n, &dtype)?;
                    part.with_column(null_series.into())?;
                }
                let mut order: Vec<&str> = self.grouping_cols.iter().map(|s| s.as_str()).collect();
                for name in part.get_column_names() {
                    if !self.grouping_cols.iter().any(|g| g == name) {
                        order.push(name);
                    }
                }
                part = part.select(order)?;
                parts.push(part);
            }
        }

        if parts.is_empty() {
            return Ok(super::DataFrame::from_polars_with_options(
                PlDataFrame::empty(),
                self.case_sensitive,
            ));
        }
        let order: Vec<String> = parts[0]
            .schema()
            .iter_names()
            .map(|s| s.to_string())
            .collect();
        for p in parts.iter_mut().skip(1) {
            *p = p.select(order.as_slice())?;
        }
        let lazy_frames: Vec<_> = parts.into_iter().map(|p| p.lazy()).collect();
        let out = polars::prelude::concat(lazy_frames, UnionArgs::default())?.collect()?;
        Ok(super::DataFrame::from_polars_with_options(
            out,
            self.case_sensitive,
        ))
    }
}

fn null_series_for_dtype(name: &str, n: usize, dtype: &DataType) -> Result<Series, PolarsError> {
    let name = name.into();
    let s = match dtype {
        DataType::Int32 => Series::new(name, vec![None::<i32>; n]),
        DataType::Int64 => Series::new(name, vec![None::<i64>; n]),
        DataType::Float32 => Series::new(name, vec![None::<f32>; n]),
        DataType::Float64 => Series::new(name, vec![None::<f64>; n]),
        DataType::String => {
            let v: Vec<Option<String>> = (0..n).map(|_| None).collect();
            Series::new(name, v)
        }
        DataType::Boolean => Series::new(name, vec![None::<bool>; n]),
        DataType::Date => Series::new(name, vec![None::<i32>; n]).cast(dtype)?,
        DataType::Datetime(_, _) => Series::new(name, vec![None::<i64>; n]).cast(dtype)?,
        _ => Series::new(name, vec![None::<i64>; n]).cast(dtype)?,
    };
    Ok(s)
}

/// After pivot, ensure columns are grouping_cols then pivot_vals order (PySpark: when values= provided, column order follows values list; #1222).
fn reorder_pivot_columns(
    pl_df: &PlDataFrame,
    grouping_cols: &[String],
    pivot_vals: &[String],
) -> Result<PlDataFrame, PolarsError> {
    let all_cols: std::collections::HashSet<String> = pl_df
        .get_column_names()
        .iter()
        .map(|s| s.to_string())
        .collect();
    let mut order: Vec<&str> = Vec::new();
    for gc in grouping_cols {
        if all_cols.contains(gc) {
            order.push(gc);
        }
    }
    for pv in pivot_vals {
        if all_cols.contains(pv) {
            order.push(pv);
        }
    }
    if order.len() == all_cols.len() {
        pl_df.select(order)
    } else {
        Ok(pl_df.clone())
    }
}

/// Reorder columns after groupBy to match PySpark order: grouping columns first, then aggregations
pub(super) fn reorder_groupby_columns(
    pl_df: &mut PlDataFrame,
    grouping_cols: &[String],
) -> Result<PlDataFrame, PolarsError> {
    const GHOST_GLOBAL_KEY: &str = "_gb_global";
    let all_cols: Vec<String> = pl_df
        .get_column_names()
        .iter()
        .map(|s| s.to_string())
        .collect();
    let mut reordered_cols: Vec<&str> = Vec::new();
    for gc in grouping_cols {
        if gc == GHOST_GLOBAL_KEY {
            continue;
        }
        if all_cols.iter().any(|c| c == gc) {
            reordered_cols.push(gc);
        }
    }
    for col_name in &all_cols {
        if col_name == GHOST_GLOBAL_KEY {
            continue;
        }
        if !grouping_cols.iter().any(|gc| gc == col_name) {
            reordered_cols.push(col_name);
        }
    }
    let out = if !reordered_cols.is_empty() && reordered_cols.len() <= all_cols.len() {
        pl_df.select(reordered_cols)?
    } else {
        pl_df.clone()
    };
    if out
        .get_column_names()
        .iter()
        .any(|c| c.as_str() == GHOST_GLOBAL_KEY)
    {
        out.drop(GHOST_GLOBAL_KEY)
    } else {
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use crate::{DataFrame, SparkSession, functions};

    fn test_df() -> DataFrame {
        let spark = SparkSession::builder()
            .app_name("agg_tests")
            .get_or_create();
        let tuples = vec![
            (1i64, 10i64, "a".to_string()),
            (1i64, 20i64, "a".to_string()),
            (2i64, 30i64, "b".to_string()),
        ];
        spark
            .create_dataframe(tuples, vec!["k", "v", "label"])
            .unwrap()
    }

    #[test]
    fn group_by_count_single_group() {
        let df = test_df();
        let grouped = df.group_by(vec!["k"]).unwrap();
        let out = grouped.count().unwrap();
        assert_eq!(out.count().unwrap(), 2);
        let cols = out.columns().unwrap();
        assert!(cols.contains(&"k".to_string()));
        assert!(cols.contains(&"count".to_string()));
    }

    #[test]
    fn group_by_sum() {
        let df = test_df();
        let grouped = df.group_by(vec!["k"]).unwrap();
        let out = grouped.sum("v").unwrap();
        assert_eq!(out.count().unwrap(), 2);
        let cols = out.columns().unwrap();
        assert!(cols.iter().any(|c| c.starts_with("sum(")));
    }

    #[test]
    fn group_by_empty_sum_drops_ghost_key() {
        let df = test_df();
        let grouped = df.group_by(vec![]).unwrap();
        let out = grouped.sum("v").unwrap();
        let cols = out.columns().unwrap();
        assert!(!cols.contains(&"_gb_global".to_string()));
        assert!(cols.iter().any(|c| c.starts_with("sum(")));
    }

    #[test]
    fn group_by_empty_groups() {
        let spark = SparkSession::builder()
            .app_name("agg_tests")
            .get_or_create();
        let tuples: Vec<(i64, i64, String)> = vec![];
        let df = spark.create_dataframe(tuples, vec!["a", "b", "c"]).unwrap();
        let grouped = df.group_by(vec!["a"]).unwrap();
        let out = grouped.count().unwrap();
        assert_eq!(out.count().unwrap(), 0);
    }

    #[test]
    fn group_by_agg_multi() {
        let df = test_df();
        let grouped = df.group_by(vec!["k"]).unwrap();
        let out = grouped
            .agg(vec![
                polars::prelude::len().alias("cnt"),
                polars::prelude::col("v").sum().alias("total"),
            ])
            .unwrap();
        assert_eq!(out.count().unwrap(), 2);
        let cols = out.columns().unwrap();
        assert!(cols.contains(&"k".to_string()));
        assert!(cols.contains(&"cnt".to_string()));
        assert!(cols.contains(&"total".to_string()));
    }

    #[test]
    fn group_by_agg_columns_multi() {
        let df = test_df();
        let grouped = df.group_by(vec!["k"]).unwrap();
        let v_col = functions::col("v");
        let aggs = vec![functions::count(&v_col), functions::sum(&v_col)];
        let out = grouped.agg_columns(aggs).unwrap();
        assert_eq!(out.count().unwrap(), 2);
        let cols = out.columns().unwrap();
        assert!(cols.contains(&"k".to_string()));
        assert_eq!(cols.len(), 3);
    }
}
