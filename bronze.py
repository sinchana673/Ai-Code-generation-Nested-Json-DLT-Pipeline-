import dlt
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ----------------------------
# Widgets (DLT-safe)
# ----------------------------
dbutils.widgets.text("catalog_name", "")
dbutils.widgets.text("schema_name", "")
dbutils.widgets.text("volume_name", "")

def _get_volume_path() -> str:
    return f"/Volumes/{dbutils.widgets.get('catalog_name')}/" \
           f"{dbutils.widgets.get('schema_name')}/" \
           f"{dbutils.widgets.get('volume_name')}/*.json"

# ----------------------------
# Explicit recipe schema
# ----------------------------
RECIPE_STRUCT = T.StructType([
    T.StructField("Contient", T.StringType()),
    T.StructField("Country_State", T.StringType()),
    T.StructField("URL", T.StringType()),
    T.StructField("cuisine", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("description", T.StringType()),
    T.StructField("rating", T.DoubleType()),
    T.StructField("prep_time", T.DoubleType()),
    T.StructField("cook_time", T.DoubleType()),
    T.StructField("total_time", T.DoubleType()),
    T.StructField("serves", T.StringType()),
    T.StructField("ingredients", T.ArrayType(T.StringType())),
    T.StructField("instructions", T.ArrayType(T.StringType())),
    T.StructField(
        "nutrients",
        T.StructType([
            T.StructField("calories", T.DoubleType()),
            T.StructField("fat", T.DoubleType()),
            T.StructField("carbohydrates", T.DoubleType()),
            T.StructField("protein", T.DoubleType()),
            T.StructField("sugar", T.DoubleType()),
            T.StructField("sodium", T.DoubleType()),
        ])
    )
])

BRONZE_SCHEMA = T.MapType(T.StringType(), RECIPE_STRUCT)

# ----------------------------
# Bronze table
# ----------------------------
@dlt.table(
    name="bronze_us_recipes",
    comment="Raw recipes ingested from JSON with validated schema."
)
@dlt.expect("recipe_id_not_null", "recipe_id IS NOT NULL")
def bronze_us_recipes():

    raw_df = (
        spark.read
        .option("multiline", "true")
        .option("allowNonNumericNumbers", "true")
        .schema(BRONZE_SCHEMA)
        .json(_get_volume_path())
    )

    # Safe Spark-native map explosion
    exploded_df = (
        raw_df
        .select(F.explode_outer(F.map_entries(F.col(raw_df.columns[0]))).alias("kv"))
        .select(
            F.col("kv.key").alias("recipe_id"),
            F.col("kv.value").alias("recipe")
        )
        .filter(F.col("recipe").isNotNull())
    )

    return exploded_df.select(
        "recipe_id",
        F.col("recipe.Contient").alias("continent"),
        F.col("recipe.Country_State").alias("country_state"),
        F.col("recipe.URL").alias("url"),
        F.col("recipe.cuisine").alias("cuisine"),
        F.col("recipe.title").alias("title"),
        F.col("recipe.description").alias("description"),
        F.col("recipe.rating").alias("rating"),
        F.col("recipe.prep_time").alias("prep_time"),
        F.col("recipe.cook_time").alias("cook_time"),
        F.col("recipe.total_time").alias("total_time"),
        F.col("recipe.serves").alias("serves"),
        F.col("recipe.ingredients").alias("ingredients"),
        F.col("recipe.instructions").alias("instructions"),
        F.col("recipe.nutrients").alias("nutrients")
    )
