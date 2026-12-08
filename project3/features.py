"""Priprema podataka i feature-a za Projekat 3."""

from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

ROADS_SCHEMA = StructType([
    StructField("id", LongType()), StructField("highway", StringType()), StructField("name", StringType()),
    StructField("maxspeed", IntegerType()), StructField("lanes", IntegerType()),
    StructField("oneway", IntegerType()), StructField("surface", StringType()),
    StructField("lit", IntegerType()), StructField("bridge", IntegerType()),
    StructField("tunnel", IntegerType()), StructField("n_nodes", IntegerType()),
    StructField("length_m", DoubleType()), StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("version", IntegerType()), StructField("changeset", LongType()),
    StructField("uid", LongType()), StructField("timestamp", TimestampType()),
    StructField("year", IntegerType())])

MAJOR = ["motorway", "trunk", "primary", "secondary",
         "motorway_link", "trunk_link", "primary_link", "secondary_link"]
VEHICLE_HW = MAJOR + ["tertiary", "tertiary_link", "unclassified", "residential", "living_street",
                      "service", "track", "road", "busway"]

NUMERIC_BASE = ["oneway", "lit", "bridge", "tunnel", "n_nodes", "length_m", "log_length",
                "lanes_f", "has_lanes", "lat", "lon", "year", "version", "has_name"]


def load_roads(spark, base):
    return (spark.read.option("header", True).option("escape", '"')
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .schema(ROADS_SCHEMA).csv(f"{base.rstrip('/')}/roads.csv"))


def bucket_col():
    return F.abs(F.xxhash64(F.col("id"))) % 100


def prepare(df, task):
    # Sinteticki redovi (negativan id) su kopije pravih puteva sa malo pomerenim koordinatama.
    # Da ostanu, kopija bi mogla da zavrsi u test skupu dok je original u treningu.
    df = df.filter(F.col("id") > 0)
    df = df.filter(F.col("highway").isin(VEHICLE_HW)).filter(F.col("length_m") > 0)
    df = (df.fillna({"oneway": 0, "lit": 0, "bridge": 0, "tunnel": 0, "surface": "unknown"})
            .withColumn("has_lanes", F.col("lanes").isNotNull().cast("int"))
            .withColumn("lanes_f", F.coalesce(F.col("lanes"), F.lit(0)).cast("double"))
            .withColumn("log_length", F.log1p("length_m"))
            .withColumn("has_name", (F.coalesce(F.length("name"), F.lit(0)) > 0).cast("int"))
            .withColumn("bucket", bucket_col()))
    if task == "regression":
        df = df.withColumn("label", F.when(F.col("maxspeed").between(5, 140),
                                           F.col("maxspeed").cast("double")))
    else:
        df = (df.withColumn("has_maxspeed", F.col("maxspeed").isNotNull().cast("int"))
                .withColumn("maxspeed_f", F.coalesce(F.col("maxspeed"), F.lit(0)).cast("double"))
                .withColumn("label", F.col("highway").isin(MAJOR).cast("double")))
    return df


def feature_stages(task):
    cats = ["surface"] + (["highway"] if task == "regression" else [])
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in cats]
    ohe = OneHotEncoder(inputCols=[f"{c}_idx" for c in cats], outputCols=[f"{c}_ohe" for c in cats],
                        handleInvalid="keep")
    numeric = NUMERIC_BASE + (["maxspeed_f", "has_maxspeed"] if task == "classification" else [])
    asm = VectorAssembler(inputCols=numeric + [f"{c}_ohe" for c in cats], outputCol="features",
                          handleInvalid="keep")
    return idx + [ohe, asm]


def feature_names(model, task):
    numeric = NUMERIC_BASE + (["maxspeed_f", "has_maxspeed"] if task == "classification" else [])
    names = list(numeric)
    for st in model.stages:
        if st.__class__.__name__ == "StringIndexerModel":
            col = st.getInputCol()
            names += [f"{col}={lab}" for lab in st.labels]
    return names


def build_pipeline(task, estimator):
    return Pipeline(stages=feature_stages(task) + [estimator])
