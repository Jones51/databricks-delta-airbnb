"""Checks that the pinned Spark and Delta versions work together, using a minimal MERGE."""


def test_merge_updates_and_inserts(spark):
    spark.sql("CREATE TABLE smoke (id BIGINT, value STRING) USING DELTA")
    spark.sql("INSERT INTO smoke VALUES (1, 'old'), (2, 'same')")

    spark.sql("""
        MERGE INTO smoke AS t
        USING (SELECT * FROM VALUES (1L, 'new'), (3L, 'inserted') AS v(id, value)) AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    rows = [tuple(r) for r in spark.table("smoke").orderBy("id").collect()]
    assert rows == [(1, "new"), (2, "same"), (3, "inserted")]
