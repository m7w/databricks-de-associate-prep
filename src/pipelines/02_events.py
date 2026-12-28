from pyspark import pipelines as dp
from pyspark.sql import Window
import pyspark.sql.functions as F

SCHEMA = (
    "event_id string, customer_id string, amount double, currency string, date string"
)


@dp.table(name="events_raw")
def events_raw():
    secret_scope = spark.conf.get("secret_scope")
    username = dbutils.secrets.get(scope=secret_scope, key="kafka_user")
    password = dbutils.secrets.get(scope=secret_scope, key="kafka_password")
    kafka_jaas_config = (
        f"kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule "
        f'required username="{username}" password="{password}";'
    )

    kafka_options = {
        "kafka.bootstrap.servers": spark.conf.get("kafka_bootstrap_servers"),
        "subscribe": spark.conf.get("kafka_topic"),
        "startingOffsets": "earliest",
        "failOnDataLoss": "false",
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-256",
        "kafka.sasl.jaas.config": kafka_jaas_config,
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.location": spark.conf.get("kafka_ca_location"),
    }

    return (
        spark.readStream.format("kafka")
        .options(**kafka_options)
        .load()
        .select(
            F.col("key").cast("string"),
            F.col("value").cast("string"),
            "topic",
            "partition",
            "offset",
            "timestamp",
            F.current_timestamp().alias("ingested_at"),
        )
    )


@dp.temporary_view(name="events_parsed")
def events_parsed():
    return (
        spark.readStream.table("events_raw")
        .select(
            F.from_json(F.col("value"), SCHEMA).alias("parsed_data"),
            F.col("value"),
            F.col("topic"),
            F.col("timestamp").alias("broker_ts"),
        )
        .select("parsed_data.*", "topic", "broker_ts")
        .withColumn("event_ts", F.try_to_timestamp("date"))
        .withColumn("event_date", F.to_date("event_ts"))
        .drop("date")
    )


@dp.table(name="events_clean")
@dp.expect_or_drop("valid_currency", "currency IN ('USD', 'BYN')")
@dp.expect_or_drop("valid_event_id", "event_id IS NOT null")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT null")
@dp.expect_or_drop("valid_amount", "amount IS NOT null")
@dp.expect_or_drop("valid_event_ts", "event_ts IS NOT null")
def events_clean():
    return (
        spark.readStream.table("events_parsed")
        .select(
            "event_id",
            "customer_id",
            "amount",
            "currency",
            "event_ts",
            "event_date",
            "topic",
            "broker_ts",
        )
        .withWatermark("event_ts", "24 hours")
        .dropDuplicatesWithinWatermark(["event_id"])
    )


@dp.table(name="events_enriched")
def events_enriched():
    events = spark.readStream.table("events_clean")

    w = Window.partitionBy("currency").orderBy("rate_date")
    rates = (
        spark.read.table("currency_rates")
        .withColumn("start_at", F.to_date("rate_date"))
        .withColumn("end_at", F.lead("start_at").over(w))
    )

    return events.join(
        rates,
        on=(events.currency == rates.currency)
        & (events.event_date >= rates.start_at)
        & ((events.event_date < rates.end_at) | rates.end_at.isNull()),
        how="left",
    ).select(
        events.event_id,
        events.customer_id,
        events.amount,
        events.currency,
        F.round(events.amount / F.coalesce(rates.rate, F.lit(1.0)), 2).alias(
            "amount_byn"
        ),
        events.event_ts,
        events.event_date,
    )
