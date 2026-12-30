//! ANSI SQL semantics helpers (spark.sql.ansi.enabled).

use polars::prelude::*;
use robin_sparkless_core::EngineError;

use crate::decimal_arithmetic::BinaryOp;
use crate::udf_context::get_thread_ansi_enabled;

pub(crate) fn arithmetic_field(fields: &[Field]) -> PolarsResult<Field> {
    let dtype = match (&fields[0].dtype, &fields[1].dtype) {
        (left, DataType::Unknown(_)) => left.clone(),
        (DataType::Unknown(_), right) => right.clone(),
        (DataType::Date, DataType::Int32 | DataType::Int64) => DataType::Date,
        (DataType::Datetime(unit, time_zone), DataType::Duration(_)) => {
            DataType::Datetime(*unit, time_zone.clone())
        }
        (DataType::Int8, DataType::Int8) => DataType::Int8,
        (DataType::Int16, DataType::Int16) => DataType::Int16,
        (DataType::Int32, DataType::Int32) => DataType::Int32,
        (DataType::Int32 | DataType::Int64, DataType::Int32 | DataType::Int64) => DataType::Int64,
        (DataType::Float32, DataType::Float32) => DataType::Float32,
        _ => DataType::Float64,
    };
    Ok(Field::new(fields[0].name().clone(), dtype))
}

/// Build divide expression: ANSI-on throws on divide-by-zero at evaluation; off returns null (PySpark 3.5).
pub fn div_expr(left: Expr, right: Expr) -> Expr {
    crate::column::pyspark_binary_arithmetic_expr(
        left,
        right,
        BinaryOp::Divide,
        get_thread_ansi_enabled(),
        crate::udf_context::get_thread_decimal_allow_precision_loss(),
    )
}

fn arithmetic_expr(left: Expr, right: Expr, op: BinaryOp) -> Expr {
    let ansi = get_thread_ansi_enabled();
    left.map_many(
        move |cols| {
            use crate::udfs::*;
            // Only try_* returns NULL for integer overflow with ANSI off.
            if crate::column::pyspark_integer_type(cols[0].dtype(), cols[1].dtype()).is_some() {
                return crate::column::expect_col(pyspark_exact_binary_arith(
                    cols,
                    "arithmetic",
                    op,
                    ansi,
                    false,
                ));
            }
            crate::column::expect_col(match (op, ansi) {
                (BinaryOp::Add, true) => apply_ansi_add(cols),
                (BinaryOp::Subtract, true) => apply_ansi_subtract(cols),
                (BinaryOp::Multiply, true) => apply_ansi_multiply(cols),
                (BinaryOp::Add, false) => apply_try_add(cols),
                (BinaryOp::Subtract, false) => apply_try_subtract(cols),
                (BinaryOp::Multiply, false) => apply_try_multiply(cols),
                (BinaryOp::Divide, _) => unreachable!(),
            })
        },
        &[right],
        |_schema, fields| {
            if let Some(dtype) =
                crate::column::pyspark_integer_type(fields[0].dtype(), fields[1].dtype())
            {
                return Ok(Field::new(fields[0].name().clone(), dtype));
            }
            arithmetic_field(fields)
        },
    )
}

pub fn add_expr(left: Expr, right: Expr) -> Expr {
    arithmetic_expr(left, right, BinaryOp::Add)
}

pub fn sub_expr(left: Expr, right: Expr) -> Expr {
    arithmetic_expr(left, right, BinaryOp::Subtract)
}

pub fn mul_expr(left: Expr, right: Expr) -> Expr {
    arithmetic_expr(left, right, BinaryOp::Multiply)
}

/// Map EngineError for ANSI violations (for eager paths).
pub fn ansi_err(msg: impl Into<String>) -> EngineError {
    EngineError::invalid_input(format!("[ARITHMETIC_OVERFLOW] {}", msg.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_arithmetic_wraps_integers_and_divides_as_double() {
        let mut plan = df!("x" => [i32::MAX], "y" => [1i32], "z" => [2i32])
            .unwrap()
            .lazy()
            .select([
                add_expr(col("x"), col("y")).alias("sum"),
                sub_expr(col("x"), col("y")).alias("diff"),
                mul_expr(col("x"), col("z")).alias("product"),
                div_expr(col("y"), col("z")).alias("quotient"),
            ]);
        let schema = plan.collect_schema().unwrap();
        let out = plan.collect().unwrap();
        assert_eq!(schema.as_ref(), out.schema().as_ref());
        assert_eq!(
            out.column("sum").unwrap().i32().unwrap().get(0),
            Some(i32::MIN)
        );
        assert_eq!(
            out.column("diff").unwrap().i32().unwrap().get(0),
            Some(i32::MAX - 1)
        );
        assert_eq!(
            out.column("product").unwrap().i32().unwrap().get(0),
            Some(-2)
        );
        assert_eq!(
            out.column("quotient").unwrap().f64().unwrap().get(0),
            Some(0.5)
        );
    }
}
