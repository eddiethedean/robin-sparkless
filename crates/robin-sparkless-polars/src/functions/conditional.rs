//! Conditional expression builders.

use super::imports::*;
use super::numeric::expr_coerce_to_boolean;

/// Polars evaluates both branches of a ternary. Null out inactive inputs
/// before the checked kernels run, including kernels nested inside an arm.
/// Do this at construction time even when ANSI is currently off: the same
/// expression may be rebound to a different session setting at analysis.
pub(crate) fn mask_ansi_inputs(expr: Expr, active: &Expr) -> Expr {
    use crate::decimal_arithmetic::BinaryOp;
    expr.map_expr(|mut node| {
        if let Expr::AnonymousFunction { input, fmt_str, .. } = &mut node {
            let marker = fmt_str.as_str();
            if matches!(
                marker,
                "cast_integer" | "unary_overflow_guard" | "pyspark_mod" | "pyspark_pmod"
            ) || BinaryOp::from_expr_marker(marker).is_some()
                || BinaryOp::from_engine_expr_marker(marker).is_some()
            {
                for operand in input {
                    *operand = polars::prelude::when(active.clone())
                        .then(operand.clone())
                        .otherwise(lit(NULL));
                }
            }
        }
        node
    })
}

/// PySpark-style conditional expression builder.
///
/// # Example
/// ```
/// use robin_sparkless_polars::functions::{col, lit_i64, lit_str, when};
///
/// // when(condition).then(value).otherwise(fallback)
/// let expr = when(&col("age").gt(lit_i64(18).into_expr()))
///     .then(&lit_str("adult"))
///     .otherwise(&lit_str("minor"));
/// ```
/// Condition must be Boolean; then/else can be any type (#680). String conditions coerced via expr_coerce_to_boolean.
pub fn when(condition: &Column) -> WhenBuilder {
    WhenBuilder::new(expr_coerce_to_boolean(condition.expr().clone()))
}

/// Two-arg when(condition, value): returns value where condition is true, null otherwise (PySpark when(cond, val)).
/// Condition must be Boolean; value can be any type (#680). String conditions coerced via expr_coerce_to_boolean.
pub fn when_then_otherwise_null(condition: &Column, value: &Column) -> Column {
    when(condition)
        .then(value)
        .otherwise(&super::lit_null_untyped())
}

/// Builder for when-then-otherwise expressions
pub struct WhenBuilder {
    condition: Expr,
}

impl WhenBuilder {
    fn new(condition: Expr) -> Self {
        WhenBuilder { condition }
    }

    /// Specify the value when condition is true (condition already cast to Boolean in when()).
    pub fn then(self, value: &Column) -> ThenBuilder {
        let active = self.condition.fill_null(lit(false));
        let result = mask_ansi_inputs(value.expr().clone(), &active);
        ThenBuilder {
            remaining: active.clone().not(),
            branches: vec![(active, result)],
        }
    }

    /// Specify the value when condition is false.
    /// Note: In PySpark, when(cond).otherwise(val) requires a .then() first.
    pub fn otherwise(self, _value: &Column) -> Result<Column, PolarsError> {
        Err(PolarsError::InvalidOperation(
            "when().otherwise() requires .then() to be called first. Use when(cond).then(val1).otherwise(val2)"
                .into(),
        ))
    }
}

/// Builder for chaining when-then clauses before finalizing with otherwise
pub struct ThenBuilder {
    remaining: Expr,
    branches: Vec<(Expr, Expr)>,
}

/// Builder for an additional when-then clause (returned by ThenBuilder::when).
pub struct ChainedWhenBuilder {
    inner: ThenBuilder,
    condition: Expr,
}

impl ThenBuilder {
    /// Chain an additional when-then clause.
    pub fn when(self, condition: &Column) -> ChainedWhenBuilder {
        let condition = mask_ansi_inputs(
            expr_coerce_to_boolean(condition.expr().clone()),
            &self.remaining,
        )
        .fill_null(lit(false));
        ChainedWhenBuilder {
            inner: self,
            condition,
        }
    }

    /// Finalize the expression with the fallback value.
    pub fn otherwise(self, value: &Column) -> Column {
        let mut expr = mask_ansi_inputs(value.expr().clone(), &self.remaining);
        for (condition, result) in self.branches.into_iter().rev() {
            expr = polars::prelude::when(condition)
                .then(result)
                .otherwise(expr);
        }
        Column::from_expr(expr, None)
    }
}

impl ChainedWhenBuilder {
    /// Set the value for the current when clause.
    pub fn then(mut self, value: &Column) -> ThenBuilder {
        let active = self.inner.remaining.clone().and(self.condition.clone());
        self.inner.remaining = self.inner.remaining.and(self.condition.clone().not());
        self.inner.branches.push((
            self.condition,
            mask_ansi_inputs(value.expr().clone(), &active),
        ));
        self.inner
    }
}
