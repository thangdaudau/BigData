"""Khung chung của bảng silver từng nguồn: trường chung của A và B, cùng trường riêng mỗi nguồn."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from fraud_lambda.config import HEARTBEAT, WINDOWS

TIME_FORMAT = "yyyy-MM-dd HH:mm:ss"

# --- Bản tin trên Kafka (mục 2.2) ---
B_NUMERIC = ["session_duration_sec", "failed_attempts_before_success", "account_age_days"]
B_CATEGORICAL = [
    "merchant_category",
    "merchant_location",
    "card_present_cnp",
    "order_shipping_speed",
    "ip_address_type",
    "network_carrier_type",
    "cvv_match_status",
    "three_ds_auth_result",
    "tokenization_used",
    "account_credential_change_recency",
    "segment",
]
# 14 thuộc tính riêng của nguồn B, giữ nguyên tên ở silver
B_EXTRA = B_NUMERIC + B_CATEGORICAL

MESSAGE_A = StructType(
    [
        StructField("TRANSACTION_ID", LongType()),
        StructField("TX_DATETIME", StringType()),
        StructField("CUSTOMER_ID", LongType()),
        StructField("TERMINAL_ID", LongType()),
        StructField("TX_AMOUNT", DoubleType()),
        StructField(HEARTBEAT, StringType()),
    ]
)

MESSAGE_B = StructType(
    [
        StructField("transaction_id", StringType()),
        StructField("transaction_datetime", StringType()),
        StructField("customer_id", StringType()),
        StructField("transaction_amount", DoubleType()),
        StructField("session_duration_sec", DoubleType()),
        StructField("failed_attempts_before_success", IntegerType()),
        StructField("account_age_days", IntegerType()),
        *[StructField(c, StringType()) for c in B_CATEGORICAL],
        StructField(HEARTBEAT, StringType()),
    ]
)

MESSAGE_LABEL = StructType(
    [
        StructField("SOURCE", StringType()),
        StructField("TRANSACTION_ID", StringType()),
        StructField("TX_FRAUD", IntegerType()),
        StructField("FEEDBACK_DATETIME", StringType()),
        StructField(HEARTBEAT, StringType()),
    ]
)

# Trường thời điểm (dùng để chia phân vùng `day` ở bronze)
EVENT_TIME_FIELD = {"tx_a": "TX_DATETIME", "tx_b": "transaction_datetime"}
MESSAGE = {"tx_a": MESSAGE_A, "tx_b": MESSAGE_B, "fraud_feedbacks": MESSAGE_LABEL}

# --- Silver (mục 3.1) ---
COMMON = ["tx_id", "source", "event_time", "customer_id", "amount"]
SILVER_COLUMNS = {"A": [*COMMON, "terminal_id"], "B": [*COMMON, *B_EXTRA]}

# --- Đặc trưng và đầu vào mô hình (mục 2.4) ---
TIME_FEATURES = ["TX_DURING_WEEKEND", "TX_DURING_NIGHT"]
CUSTOMER_FEATURES = [
    *[
        name
        for n in WINDOWS
        for name in (
            f"CUSTOMER_ID_NB_TX_{n}DAY_WINDOW",
            f"CUSTOMER_ID_AVG_AMOUNT_{n}DAY_WINDOW",
        )
    ],
    "CUSTOMER_ID_AMOUNT_RATIO_30DAY_WINDOW",
]
TERMINAL_FEATURES = [
    name
    for n in WINDOWS
    for name in (f"TERMINAL_ID_NB_TX_{n}DAY_WINDOW", f"TERMINAL_ID_RISK_{n}DAY_WINDOW")
]
MODEL_INPUTS = {
    "A": ["amount", *TIME_FEATURES, *CUSTOMER_FEATURES, *TERMINAL_FEATURES],
    "B": ["amount", *B_EXTRA, *TIME_FEATURES, *CUSTOMER_FEATURES],
}
# Đặc trưng do đường ống tính (Speed và Batch phải cho cùng giá trị)
COMPUTED_FEATURES = {
    "A": [*TIME_FEATURES, *CUSTOMER_FEATURES, *TERMINAL_FEATURES],
    "B": [*TIME_FEATURES, *CUSTOMER_FEATURES],
}
# Một dòng của gold/features
FEATURE_COLUMNS = {s: ["tx_id", "event_time", "customer_id", *MODEL_INPUTS[s]] for s in "AB"}
LABEL = "TX_FRAUD"
