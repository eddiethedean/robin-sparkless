"""Ordered counts use the operand's evaluated nullness, including cast literals."""

import pytest

from sparkless_testing import get_imports

imports = get_imports()
F = imports.F
Window = imports.Window


@pytest.mark.parametrize(
    "frame,expected,nonnull",
    [
        ("running", [1, 2, 3, 1], [1, 1, 2, 0]),
        ("rows", [1, 2, 2, 1], [1, 1, 1, 0]),
        ("following", [1, 1, 0, 0], [0, 1, 0, 0]),
        ("range", [1, 2, 1, 1], [1, 1, 1, 0]),
    ],
)
def test_count_ordered_operands(spark, frame, expected, nonnull):
    df = spark.createDataFrame(
        [(1, 4, 8), (2, 5, None), (1, 2, None), (1, 1, 3)], "g int, a int, v int"
    )
    w = Window.partitionBy("g").orderBy("a")
    if frame == "rows":
        w = w.rowsBetween(-1, 0)
    elif frame == "following":
        w = w.rowsBetween(1, 1)
    elif frame == "range":
        w = w.rangeBetween(-1, 0)

    for operand, counts in [
        (F.lit(1.1).cast("float"), expected),
        (F.lit("1.1").cast("double"), expected),
        (F.lit(1) + F.lit(2), expected),
        (F.lit(1), expected),
        ("*", expected),
        (F.lit(None).cast("int"), [0] * 4),
        (F.col("v"), nonnull),
        (F.col("v") + 1, nonnull),
    ]:
        count = F.count(operand).over(w)
        result = df.withColumn("n", count).orderBy("a")
        assert result.schema["n"].dataType.simpleString() == "bigint"
        assert [row.n for row in result.collect()] == counts
        assert [
            row.n for row in df.select("a", count.alias("n")).orderBy("a").collect()
        ] == counts


def test_count_converted_literal(spark):
    df = spark.createDataFrame([(1, 1), (1, 2), (2, 3)], ["g", "a"])
    w = Window.partitionBy("g").orderBy("a")
    previous = spark.conf.get("spark.sql.ansi.enabled", "false")
    try:
        spark.conf.set("spark.sql.ansi.enabled", "false")
        for value, dtype, expected, total in [
            ("1", "int", [1, 2, 1], 3),
            ("bad", "int", [0, 0, 0], 0),
            ("true", "boolean", [1, 2, 1], 3),
            ("1.1", "double", [1, 2, 1], 3),
        ]:
            operand = F.lit(value).cast(dtype)
            result = df.withColumn("n", F.count(operand).over(w)).orderBy("a")
            assert [row.n for row in result.collect()] == expected
            assert df.agg(F.count(operand).alias("n")).collect()[0].n == total
    finally:
        spark.conf.set("spark.sql.ansi.enabled", previous)


def test_count_scalar_functions_and_conditionals(spark):
    df = spark.createDataFrame([(1, 1), (1, 2), (2, 3)], ["g", "a"])
    w = Window.partitionBy("g").orderBy("a")
    for operand in [
        F.abs(F.lit(-1)),
        -F.lit(1),
        F.sqrt(F.lit(4)),
        F.floor(F.lit(1.5)),
        F.upper(F.lit("abc")),
        F.length(F.lit("abc")),
        F.lit(1).isNull(),
        F.coalesce(F.lit(None), F.lit(2)),
        F.when(F.lit(True), 1).otherwise(0),
    ]:
        assert df.agg(F.count(operand).alias("n")).first().n == 3
        rows = df.withColumn("n", F.count(operand).over(w)).orderBy("a").collect()
        assert [r.n for r in rows] == [1, 2, 1]


def test_count_unbounded_rows(spark):
    df = spark.createDataFrame(
        [(1, 2, None), (1, 3, 8), (1, 1, 5), (2, 4, None)], "g int, a int, v int"
    )
    w = Window.partitionBy("g").orderBy("a")
    for start, end, totals, nonnull in [
        (0, Window.unboundedFollowing, [3, 2, 1, 1], [2, 1, 1, 0]),
        (Window.unboundedPreceding, -1, [0, 1, 2, 0], [0, 1, 1, 0]),
        (
            Window.unboundedPreceding,
            Window.unboundedFollowing,
            [3, 3, 3, 1],
            [2, 2, 2, 0],
        ),
    ]:
        frame = w.rowsBetween(start, end)
        rows = (
            df.select(
                "a",
                F.count("*").over(frame).alias("n"),
                F.count("v").over(frame).alias("m"),
            )
            .orderBy("a")
            .collect()
        )
        assert [r.n for r in rows] == totals
        assert [r.m for r in rows] == nonnull


def test_count_range_includes_peers_and_null_sort_keys(spark):
    df = spark.createDataFrame(
        [
            (1, 1, 1, None),
            (2, 1, 1, 5),
            (3, 1, 2, 6),
            (4, 2, None, 7),
            (5, 2, None, None),
            (6, 2, 3, 8),
        ],
        "id int, g int, a int, v int",
    )
    w = Window.partitionBy("g").orderBy("a")
    desc = Window.partitionBy("g").orderBy(F.desc("a"))
    for frame, totals, nonnull in [
        (w, [2, 2, 3, 2, 2, 3], [1, 1, 2, 1, 1, 2]),
        (w.rangeBetween(-1, 0), [2, 2, 3, 2, 2, 1], [1, 1, 2, 1, 1, 1]),
        (
            w.rangeBetween(Window.unboundedPreceding, 0),
            [2, 2, 3, 2, 2, 3],
            [1, 1, 2, 1, 1, 2],
        ),
        (
            desc.rangeBetween(0, Window.unboundedFollowing),
            [2, 2, 3, 2, 2, 3],
            [1, 1, 2, 1, 1, 2],
        ),
        (desc.rangeBetween(-1, 0), [3, 3, 1, 2, 2, 1], [2, 2, 1, 1, 1, 1]),
    ]:
        rows = (
            df.select(
                "id",
                F.count(F.lit(1)).over(frame).alias("n"),
                F.count("v").over(frame).alias("m"),
            )
            .orderBy("id")
            .collect()
        )
        assert [r.n for r in rows] == totals
        assert [r.m for r in rows] == nonnull
