import dlt
from pyspark.sql import functions as F

# ----------------------------
# Gold: avg rating by cuisine
# ----------------------------
@dlt.table(
    name="gold_avg_rating_by_cuisine",
    comment="Average recipe rating grouped by cuisine."
)
def gold_avg_rating_by_cuisine():

    return (
        dlt.read("silver_recipes")
        .filter(F.col("rating").isNotNull())
        .groupBy("cuisine")
        .agg(
            F.avg("rating").alias("avg_rating"),
            F.count("*").alias("recipe_count")
        )
    )


# ----------------------------
# Gold: avg cook time by country/state
# ----------------------------
@dlt.table(
    name="gold_avg_cook_time_by_country",
    comment="Average cook time by country or state."
)
def gold_avg_cook_time_by_country():

    return (
        dlt.read("silver_recipes")
        .filter(F.col("cook_time").isNotNull())
        .groupBy("country_state")
        .agg(
            F.avg("cook_time").alias("avg_cook_time"),
            F.count("*").alias("recipe_count")
        )
    )


# ----------------------------
# Gold: top ingredients
# ----------------------------
@dlt.table(
    name="gold_top_ingredients",
    comment="Most frequently used ingredients across recipes."
)
def gold_top_ingredients():

    return (
        dlt.read("silver_ingredients")
        .groupBy("ingredient")
        .agg(F.count("*").alias("recipe_count"))
        .orderBy(F.desc("recipe_count"))
    )
