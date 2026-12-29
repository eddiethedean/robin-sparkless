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
        (lambda: F.col("a") % F.lit(0), "REMAINDER_BY_ZERO", None),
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
    with pytest.raises(ArithmeticError, match="REMAINDER_BY_ZERO"):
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


@pytest.mark.parametrize("dtype,bits", [("int", 32), ("long", 64)])
@pytest.mark.parametrize("operation", [F.abs, lambda col: -col], ids=["abs", "negate"])
def test_minimum_signed_value(spark, dtype, bits, operation):
    minimum = -(1 << (bits - 1))
    spark.conf.set("spark.sql.ansi.enabled", "false")
    df = spark.createDataFrame([(minimum,), (None,)], f"x {dtype}")
    expr = operation(df.x).alias("n")
    assert [r.n for r in df.select(expr).collect()] == [minimum, None]
    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(ArithmeticError, match="ARITHMETIC_OVERFLOW"):
        df.select(expr).collect()


def test_pmod_broadcast_sign_and_null_dividend(spark):
    df = spark.createDataFrame([(-7, -2), (7, 2), (None, 0)], "a int, b int")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    zero = F.pmod(df.a, F.lit(0)).alias("zero")
    assert [r.zero for r in df.select(zero).collect()] == [None] * 3
    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(ArithmeticError, match="REMAINDER_BY_ZERO"):
        df.select(zero).collect()
    out = df.select(
        F.pmod(df.a, df.b).alias("signed"),
        F.pmod(df.a, F.lit(2)).alias("positive"),
        (df.a / df.b).alias("quotient"),
        (df.a % df.b).alias("rem"),
    )
    assert out.schema["positive"].dataType.simpleString() == "int"
    assert [(r.signed, r.positive, r.quotient, r.rem) for r in out.collect()] == [
        (-1, 1, 3.5, -1),
        (1, 1, 3.5, 1),
        (None, None, None, None),
    ]


@pytest.mark.parametrize(
    "text,dtype,legacy",
    [
        ("2147483648", "int", None),
        ("1.5", "int", 1),
        ("9223372036854775807.9", "long", 2**63 - 1),
        ("9223372036854775808", "long", None),
        ("-9223372036854775809", "long", None),
    ],
)
def test_string_integer_cast_modes(spark, text, dtype, legacy):
    df = spark.createDataFrame([(text,)], "s string")
    for ansi in ["false", "true"]:
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        assert df.select(F.try_cast(df.s, dtype).alias("n")).first().n is None
        assert spark.sql("SELECT try_cast('bad' AS BIGINT) AS n").first().n is None
        if ansi == "true":
            with pytest.raises(ValueError, match="CAST_INVALID_INPUT"):
                df.select(df.s.cast(dtype)).collect()
        else:
            assert df.select(df.s.cast(dtype).alias("n")).first().n == legacy


@pytest.mark.parametrize(
    "dtype,limit,legacy",
    [
        ("short", 32768, [-32768, 32767, 0, -1, 0]),
        ("int", 2**31, [2**31 - 1, -(2**31), 0, 2**31 - 1, -(2**31)]),
        ("long", 2**63, [2**63 - 1, -(2**63), 0, 2**63 - 1, -(2**63)]),
    ],
)
def test_floating_point_integer_cast_modes(spark, dtype, limit, legacy):
    inputs = [
        float(limit),
        float(-2 * limit if dtype == "long" else -limit - 1),
        float("nan"),
        float("inf"),
        float("-inf"),
    ]
    df = spark.createDataFrame([(x,) for x in inputs], "x double")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    expr = df.x.cast(dtype).alias("n")
    assert [r.n for r in df.select(expr).collect()] == legacy
    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(ArithmeticError, match="CAST_OVERFLOW"):
        df.select(expr).collect()
    assert all(
        r.n is None for r in df.select(F.try_cast(df.x, dtype).alias("n")).collect()
    )


@pytest.mark.parametrize(
    "sql,legacy,error",
    [
        ("2147483647 + 1", -(2**31), "ARITHMETIC_OVERFLOW"),
        ("-2147483648 - 1", 2**31 - 1, "ARITHMETIC_OVERFLOW"),
        ("-9223372036854775808 - 1", 2**63 - 1, "ARITHMETIC_OVERFLOW"),
        ("2147483647 * 2", -2, "ARITHMETIC_OVERFLOW"),
        ("-cast(-2147483648 as int)", -(2**31), "ARITHMETIC_OVERFLOW"),
        ("abs(cast(-2147483648 as int))", -(2**31), "ARITHMETIC_OVERFLOW"),
        ("7 / 0", None, "DIVIDE_BY_ZERO"),
        ("7 % 0", None, "REMAINDER_BY_ZERO"),
        ("mod(7, 0)", None, "REMAINDER_BY_ZERO"),
        ("pmod(7, 0)", None, "REMAINDER_BY_ZERO"),
    ],
)
def test_sql_arithmetic_modes(spark, sql, legacy, error):
    spark.conf.set("spark.sql.ansi.enabled", "false")
    assert spark.sql(f"SELECT {sql} AS n").first().n == legacy
    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(ArithmeticError, match=error):
        spark.sql(f"SELECT {sql} AS n").collect()


def test_sql_arithmetic_skips_inactive_branches(spark):
    spark.conf.set("spark.sql.ansi.enabled", "true")
    df = spark.createDataFrame([(-(2**31), 0), (-7, 3)], "a int, b int")
    df.createOrReplaceTempView("ansi_arithmetic_1751")
    try:
        for op, expected in [("a % b", -1), ("pmod(a,b)", 2), ("abs(a)", 7), ("-a", 7)]:
            rows = spark.sql(
                f"SELECT CASE WHEN b = 0 THEN 0 ELSE {op} END AS n "
                "FROM ansi_arithmetic_1751"
            ).collect()
            assert sorted(r.n for r in rows) == sorted([0, expected])
    finally:
        spark.catalog.dropTempView("ansi_arithmetic_1751")


def test_aggregate_cast_respects_ansi_and_preserves_names(spark):
    df = spark.createDataFrame([(1, 3000000000)], "g int, x long")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    result = df.groupBy("g").agg(F.sum("x").cast("int"))
    assert result.columns == ["g", "CAST(sum(x) AS INT)"]
    assert result.first()[1] == -1294967296
    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(ArithmeticError, match="CAST_OVERFLOW"):
        df.groupBy("g").agg(F.sum("x").cast("int")).collect()
    safe = df.groupBy("g").agg(F.try_cast(F.max("x"), "int").alias("safe"))
    assert safe.first().safe is None


@pytest.mark.parametrize("bits", [32, 64])
def test_sql_unary_integer_literals(spark, bits):
    minimum = -(1 << (bits - 1))
    for ansi in ["false", "true"]:
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        assert spark.sql("SELECT abs(1) AS n").first().n == 1
        for expr in [f"abs({minimum})", f"-({minimum})"]:
            if ansi == "true":
                with pytest.raises(ArithmeticError, match="ARITHMETIC_OVERFLOW"):
                    spark.sql(f"SELECT {expr} AS n").collect()
            else:
                assert spark.sql(f"SELECT {expr} AS n").first().n == minimum


def test_ansi_checks_only_selected_conditional_arms(spark):
    spark.conf.set("spark.sql.ansi.enabled", "false")
    df = spark.createDataFrame(
        [(2**31 - 1, 0, 3000000000), (5, 2, 3)], "a int, b int, c long"
    )
    arms = [
        (df.a + 1, 6),
        (df.a * 2, 10),
        (df.a % df.b, 1),
        (F.pmod(df.a, df.b), 1),
        (df.c.cast("int"), 3),
        ((df.a + 1) * 2, 12),
    ]
    for expr, expected in arms:
        guarded = F.when(df.b == 0, 0).otherwise(expr)
        spark.conf.set("spark.sql.ansi.enabled", "true")
        assert [r.n for r in df.select(guarded.alias("n")).collect()] == [0, expected]
        with pytest.raises(ArithmeticError):
            df.select(F.when(df.b == 0, expr).otherwise(0).alias("n")).collect()

    chained = (
        F.when(df.b == 0, 0).when(df.a % df.b == 1, df.c.cast("int")).otherwise(-1)
    )
    assert [r.n for r in df.select(chained.alias("n")).collect()] == [0, 3]
    df.createOrReplaceTempView("ansi_cast_1751")
    try:
        for sql, expected in [
            ("CAST(c AS INT)", 3),
            ("CAST(c AS INT) + 1", 4),
            ("(a % b) + 1", 2),
            ("abs(a % b)", 1),
            ("-CAST(c AS INT)", -3),
            ("pmod(a, b) * 2", 2),
        ]:
            result = spark.sql(
                f"SELECT CASE WHEN b = 0 THEN 0 ELSE {sql} END AS n FROM ansi_cast_1751"
            )
            assert [r.n for r in result.collect()] == [0, expected]
    finally:
        spark.catalog.dropTempView("ansi_cast_1751")


@pytest.mark.parametrize("ansi", ["true", "false"])
def test_decimal_remainder_preserves_scale_and_precision(spark, ansi):
    from decimal import Decimal

    spark.conf.set("spark.sql.ansi.enabled", ansi)
    for sql, dtype, value in [
        ("9007199254740993.0 % 2.0", "decimal(2,1)", "1.0"),
        ("pmod(9007199254740993.0, 2.0)", "decimal(2,1)", "1.0"),
        ("pmod(-2.5, 12.12)", "decimal(3,2)", "9.62"),
        ("pmod(-2.5, -1.2)", "decimal(2,1)", "-0.1"),
        ("1 % 123.456", "decimal(4,3)", "1.000"),
        ("cast(1 as int) % 123.456", "decimal(6,3)", "1.000"),
    ]:
        result = spark.sql(f"SELECT {sql} AS n")
        assert result.schema["n"].dataType.simpleString() == dtype
        assert result.first().n == Decimal(value)

    df = spark.createDataFrame(
        [(Decimal("9007199254740993.0"),), (None,)], "a decimal(20,1)"
    )
    for expr in [df.a % F.lit(Decimal("2.0")), F.pmod(df.a, F.lit(Decimal("2.0")))]:
        assert [r.n for r in df.select(expr.alias("n")).collect()] == [
            Decimal("1.0"),
            None,
        ]

    for expr, error in [
        ("1.0 % 0.0", "REMAINDER_BY_ZERO"),
        ("pmod(-1.0, 999.0)", "NUMERIC_VALUE_OUT_OF_RANGE"),
    ]:
        if ansi == "true":
            with pytest.raises(ArithmeticError, match=error):
                spark.sql(f"SELECT {expr} AS n").collect()
        else:
            assert spark.sql(f"SELECT {expr} AS n").first().n is None
