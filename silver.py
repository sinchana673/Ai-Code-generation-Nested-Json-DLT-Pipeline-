import dlt
from pyspark.sql import functions as F

# ----------------------------
# Silver: recipe-level table
# ----------------------------
@dlt.table(
    name="silver_recipes",
    comment="Cleaned and deduplicated recipe-level dataset."
)
@dlt.expect("valid_recipe_id", "recipe_id IS NOT NULL")
@dlt.expect("rating_valid", "rating >= 0 OR rating IS NULL")
def silver_recipes():

    df = dlt.read("bronze_us_recipes")

    cleaned_df = df.select(
        "recipe_id",
        "continent",
        "country_state",
        "url",
        "cuisine",
        "title",
        "description",
        F.col("rating").cast("double").alias("rating"),
        F.col("prep_time").cast("double").alias("prep_time"),
        F.col("cook_time").cast("double").alias("cook_time"),
        F.col("total_time").cast("double").alias("total_time"),
        "serves",
        "ingredients",
        "instructions",
        "nutrients"
    )

    return cleaned_df.dropDuplicates(["recipe_id"])


# ----------------------------
# Silver: ingredients table
# ----------------------------
@dlt.table(
    name="silver_ingredients",
    comment="One row per ingredient per recipe."
)
@dlt.expect("ingredient_not_null", "ingredient IS NOT NULL")
def silver_ingredients():

    return (
        dlt.read("silver_recipes")
        .select("recipe_id", F.explode_outer("ingredients").alias("ingredient"))
        .filter(F.col("ingredient").isNotNull() & (F.col("ingredient") != ""))
        .dropDuplicates(["recipe_id", "ingredient"])
    )


# ----------------------------
# Silver: instructions table
# ----------------------------
@dlt.table(
    name="silver_instructions",
    comment="Instruction steps with ordering per recipe."
)
@dlt.expect("instruction_not_null", "instruction IS NOT NULL")
def silver_instructions():

    return (
        dlt.read("silver_recipes")
        .select(
            "recipe_id",
            F.posexplode_outer("instructions").alias("step_number", "instruction")
        )
        .filter(F.col("instruction").isNotNull())
        .dropDuplicates(["recipe_id", "step_number"])
    )


# ----------------------------
# Silver: nutrients table
# ----------------------------
@dlt.table(
    name="silver_nutrients",
    comment="Flattened nutrition facts per recipe."
)
def silver_nutrients():

    base = dlt.read("silver_recipes")

    return base.select(
        "recipe_id",
        F.col("nutrients.calories").cast("double").alias("calories"),
        F.col("nutrients.fat").cast("double").alias("fat"),
        F.col("nutrients.carbohydrates").cast("double").alias("carbohydrates"),
        F.col("nutrients.protein").cast("double").alias("protein"),
        F.col("nutrients.sugar").cast("double").alias("sugar"),
        F.col("nutrients.sodium").cast("double").alias("sodium")
    )
