from pyspark.sql.types import StringType, StructField, StructType

# Only the fields the queries use. Giving Spark the schema skips the extra
# pass over the data it would otherwise make to infer one, and avoids
# parsing the large, irregular `payload` objects at all.
EVENT_SCHEMA = StructType([
    StructField('type', StringType()),
    StructField('repo', StructType([StructField('name', StringType())])),
])


def load_events(spark, files):
    """Read the JSON-lines files and register them as the `events` SQL view."""
    events = (spark.read
              .schema(EVENT_SCHEMA)
              .option('mode', 'DROPMALFORMED')  # skip lines that aren't valid JSON
              .json(files))
    events.createOrReplaceTempView('events')
