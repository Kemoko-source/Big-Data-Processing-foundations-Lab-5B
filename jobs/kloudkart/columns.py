"""The columns of one prepared feed line, in the order the writer COPYs them into its stage
table. Defined once, with no imports, so the Spark job (transform.py), the plain-Python rules
(plain_rules.py, used by the poller) and the writer all use the same list. Import it from
here, not through writer.py.
"""
STAGE_COLUMNS = ["line_kind", "kind", "reason", "event_key", "event_id", "session_id",
                 "customer_id", "product_id", "event_time", "event_type", "category",
                 "quantity", "unit_price", "currency", "price_ghs", "device", "city",
                 "file_name", "landed_at", "line", "line_sha256"]
