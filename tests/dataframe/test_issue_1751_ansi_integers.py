"""Integer Column operations must respect spark.sql.ansi.enabled (#1751)."""

import pytest

from sparkless_testing import get_imports

pytestmark = pytest.mark.sparkless_only
F = get_imports().F


@pytest.fixture(autouse=True)
def restore_ansi(spark):
    previous = spark.conf.get("spark.sql.ansi.enabled", "false")
    try:
        yield
    finally:
        spark.conf.set("spark.sql.ansi.enabled", previous)


@pytest.fixture
def integers(spark):
    return spark.createDataFrame(
        [(7, 2147483647, 3000000000), (None, None, None)],
        "a int, big int, wide long",
    )


@pytest.mark.parametrize(
    ("expression", "error", "wrapped"),
    [
        (lambda: F.col("a") % F.lit(0), "DIVIDE_BY_ZERO", None),
        (lambda: F.col("big") + F.col("a"), "ARITHMETIC_OVERFLOW", -2147483642),
        (lambda: -2 - F.col("big"), "ARITHMETIC_OVERFLOW", 2147483647),
        (lambda: F.col("big") * F.lit(2), "ARITHMETIC_OVERFLOW", -2),
        (lambda: F.col("wide").cast("int"), "CAST_OVERFLOW", -1294967296),
        (lambda: (F.col("wide") + 1).cast("int"), "CAST_OVERFLOW", -1294967295),
    ],
    ids=["remainder", "add", "subtract", "multiply", "cast", "cast-expression"],
)
def test_ansi_integer_errors_and_legacy_results(
    spark, integers, expression, error, wrapped
):
    spark.conf.set("spark.sql.ansi.enabled", "false")
    expr = expression().alias("value")
    result = integers.select(expr)
    assert result.schema["value"].dataType.simpleString() == "int"
    assert [row.value for row in result.collect()] == [wrapped, None]

    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(ArithmeticError, match=error):
        integers.select(expr).collect()


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_integer_width_and_nulls(spark, integers, ansi):
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    result = integers.select(
        (F.col("a") * 2).alias("product"),
        (F.col("wide") + F.col("big")).alias("total"),
        (F.col("a") + 2**53).alias("large"),
        (-10 % F.col("a")).alias("rem"),
        F.try_cast("wide", "int").alias("safe"),
    )
    assert [(f.name, f.dataType.simpleString()) for f in result.schema.fields] == [
        ("product", "int"),
        ("total", "bigint"),
        ("large", "bigint"),
        ("rem", "int"),
        ("safe", "int"),
    ]
    first, second = result.collect()
    assert first.asDict() == dict(
        product=14, total=5147483647, large=2**53 + 7, rem=-3, safe=None
    )
    assert all(value is None for value in second.asDict().values())


def test_remainder_uses_plan_ansi_setting(spark, integers):
    spark.conf.set("spark.sql.ansi.enabled", "false")
    expr = (F.col("a") % 0.0).alias("value")
    legacy = integers.select(expr)
    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(ArithmeticError, match="DIVIDE_BY_ZERO"):
        integers.select(expr).collect()
    assert [row.value for row in legacy.collect()] == [None, None]


def test_narrowing_negative_literal(spark, integers):
    spark.conf.set("spark.sql.ansi.enabled", "false")
    cast = F.lit(-2147483649).cast("int").alias("value")
    assert integers.select(cast).collect()[0].value == 2147483647
    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(ArithmeticError, match="CAST_OVERFLOW"):
        integers.select(cast).collect()


def test_long_overflow_and_remainder_boundaries(spark):
    df = spark.createDataFrame(
        [(2**63 - 1, -(2**63), -1), (None, None, 0)],
        "maximum long, minimum long, divisor int",
    )
    spark.conf.set("spark.sql.ansi.enabled", "false")
    expr = (df.maximum + 1).alias("value")
    assert [row.value for row in df.select(expr).collect()] == [-(2**63), None]
    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(ArithmeticError, match="ARITHMETIC_OVERFLOW"):
        df.select(expr).collect()
    rem = df.select((df.minimum % df.divisor).alias("value"))
    assert [row.value for row in rem.collect()] == [0, None]
