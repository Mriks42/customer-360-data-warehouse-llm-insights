"""Sessions -> who they belong to -> daily features per customer. Pure DataFrame functions.

Identity has two levels, kept apart because one never changes and the other can:

1. **In the session** (fixed): a session with a login belongs to that user_hash. That's
   `session_user_hash`, decided by sessionize.summarize and stored on the session row.
2. **On the device** (can change later): if a device has only ever logged in as one
   person, all of its sessions are theirs, the anonymous ones before the first login
   (backward) and later ones without a new login (forward).

Edge rules never guess between two people: a device that logged in as two or more users
keeps only the sessions with their own login; a session with logins by two users stays
unattributed; a device that never logs in stays anonymous and isn't in the daily table.

Because a login today can re-attribute a device's anonymous sessions from weeks ago, the
daily table is rebuilt in full from all sessions on every run (job.rebuild_daily). That's
cheap: sessions are about six times fewer rows than raw events.

Caveat: backward stitching uses logins that happen later. That's right for describing a
customer, but a model predicting the future from these features would see the future.

Spark resolves identity *inside* the usage source (device -> login hash). Resolving it
*across* sources (hash <-> email <-> customer_unique_id) is dbt's job (Phase 4).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# utm_medium values that mark a session as arriving from email or paid ads. They are the
# tags the marketing platforms put on landing URLs (generators/marketing.py UTM; a unit
# test keeps the two in sync).
EMAIL_MEDIUM = "email"
PAID_MEDIUMS = ("cpc", "paid_social", "display")


def device_owners(sessions: DataFrame) -> DataFrame:
    """(device_id, owner_hash) for devices that only ever logged in as one person."""
    return (
        sessions.groupBy("device_id")
        .agg(
            F.countDistinct("session_user_hash").alias("users"),
            # A session with two people logging in makes the device shared, even though that
            # session has no session_user_hash.
            F.max("login_user_count").alias("max_users_in_a_session"),
            F.max("session_user_hash").alias("owner_hash"),
        )
        .where((F.col("users") == 1) & (F.col("max_users_in_a_session") == 1))
        .select("device_id", "owner_hash")
    )


def attribute(sessions: DataFrame) -> DataFrame:
    """Sessions that can be attributed to a person, with `user_hash` and `identified_by`
    ('login': the session has its own login; 'device': stitched through the device)."""
    return (
        sessions.join(device_owners(sessions), "device_id", "left")
        .withColumn("user_hash", F.coalesce("session_user_hash", "owner_hash"))
        .withColumn(
            "identified_by",
            F.when(F.col("session_user_hash").isNotNull(), F.lit("login")).when(
                F.col("owner_hash").isNotNull(), F.lit("device")
            ),
        )
        .where(F.col("user_hash").isNotNull())
    )


def _count_if(condition: Column) -> Column:
    return F.sum(F.when(condition, 1).otherwise(0))


def daily_features(sessions: DataFrame) -> DataFrame:
    """One row per (activity_date, user_hash). Additive counts, so any period is a SUM;
    `devices` is the one distinct count (exact per day, not additive across days)."""
    return (
        attribute(sessions)
        .groupBy("activity_date", "user_hash")
        .agg(
            # Engagement
            F.count(F.lit(1)).alias("sessions"),
            _count_if(F.col("identified_by") == "login").alias("sessions_logged_in"),
            _count_if(F.col("identified_by") == "device").alias("sessions_stitched"),
            F.countDistinct("device_id").alias("devices"),
            F.sum("duration_seconds").alias("active_seconds"),
            F.sum("event_count").alias("events"),
            # Shopping funnel
            F.sum("product_views").alias("product_views"),
            F.sum("searches").alias("searches"),
            F.sum("add_to_carts").alias("add_to_carts"),
            F.sum("checkouts_started").alias("checkouts_started"),
            F.sum("purchases").alias("purchases"),
            _count_if((F.col("add_to_carts") > 0) & (F.col("purchases") == 0)).alias(
                "cart_abandon_sessions"
            ),
            # Acquisition
            _count_if(F.col("utm_medium") == EMAIL_MEDIUM).alias("email_sessions"),
            _count_if(F.col("utm_medium").isin(*PAID_MEDIUMS)).alias("paid_sessions"),
        )
    )
