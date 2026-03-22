import sqlite3
import datetime
import numpy as np

OUTPUT_RATE = "OutputRate"
INPUT_RATE = "InputRate"
PROCESSING_TIME = "Latency.ProcessingTime"
BACKPRESSURE = "BackpressureRate"
IDLE_RATE = "IdleRate"

FETCH_TIME = "Latency.FetchTime"
PROCESS_TIME = "Latency.ProcessTime"
FLUSH_TIME = "Latency.FlushTime"

<<<<<<< HEAD
# metric_db_path = "./data/metricDB/metricCollector.db"
# metric_db_path = "./query/taxi/saved_metrics/metricCollector.db"
# metric_db_path = "./query/taxi/saved_metrics_csv/metricCollector.db"

# source_operator = "taxiSource"
# stateful_operator = "routeFrequency"
# sink_operator = "sink"

# metric_db_path = "./query/test/saved_metrics_high_reuse/metricCollector.db"
# metric_db_path = "./query/saved_metrics_high_reuse/metricCollector.db"

metric_db_path = "./query/saved_metrics_low_reuse/metricCollector.db"

=======
metric_db_path = "query/test/data/metricDB/metricCollector.db"
>>>>>>> integration
source_operator = "testSourceOperator"
stateful_operator = "testStatefulMapper"
sink_operator = "testSink"

# Return 2 dicts: timestamps_by_worker, metric_values_by_worker
# Each dict maps worker_id -> list of values
def load_metric_by_operator(metric_name, operator_name, db_path):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    query = f"""
        SELECT operator_id, timestamp, metric_value
        FROM metrics
        WHERE metric_type= '{metric_name}' AND operator_id LIKE '{operator_name}%'
        ORDER BY rowid ASC
    """

    try:
        cursor.execute(query)
        rows = cursor.fetchall()
    except sqlite3.Error as e:
        # Bubble up a clear exception if the query fails
        raise RuntimeError(f"Database query failed: {e}") from e

    # rows is a list of tuples: (operator_id, timestamp, metric_value)
    if not rows:
        raise ValueError(
            f"No rows returned for metric_name={metric_name!r}, operator_name={operator_name!r}"
        )

    # Capture timestamp value from the very first row
    first_timestamp = rows[0][1]

    return group_rows_by_worker(rows, first_timestamp)


def group_rows_by_worker(rows, start_time_str):
    """Group rows by parsed worker id.

    Args:
        rows: iterable of (operator_id, timestamp, metric_value)

    Returns:
        (timestamps_by_worker, values_by_worker)

        Each is a dict mapping worker_id -> list. The lists are aligned (same length)
        for a given worker_id.
    """
    timestamps_by_worker = {}
    values_by_worker = {}

    for operator_id, timestamp, metric_value in rows:
        worker = _parse_worker_id(operator_id)
        # Parse the timestamp to seconds since start_time_str
        start_dt = _parse_timestamp_to_datetime(start_time_str)
        seconds_since_start = _parse_timestamp_to_seconds_since_start(
            timestamp, start_dt
        )

        timestamps_by_worker.setdefault(worker, []).append(seconds_since_start)
        values_by_worker.setdefault(worker, []).append(metric_value)

    # if value is -1, replace it with np.nan such that no dp will appear on the plot
    for worker in values_by_worker:
        values = values_by_worker[worker]
        values_by_worker[worker] = np.array([np.nan if v == -1 else v for v in values])

    return timestamps_by_worker, values_by_worker


def _parse_worker_id(operator_id):
    """Extract the worker id (the part after ':') from operator_id.
    The operator_id must contain a ':' separator and the suffix MUST be an integer.
    """
    if operator_id is None:
        raise ValueError("operator_id is None")

    if ":" not in operator_id:
        raise ValueError(f"operator_id '{operator_id}' missing ':' separator")

    _, suffix = operator_id.split(":", 1)
    if suffix == "":
        raise ValueError(f"operator_id '{operator_id}' has empty suffix after ':'")

    try:
        return int(suffix)
    except ValueError:
        raise ValueError(
            f"operator_id '{operator_id}' has non-integer suffix '{suffix}'"
        )


def _parse_timestamp_to_datetime(timestamp_str):
    fmt = "%Y-%m-%d %H:%M:%S"
    try:
        striped_time_str = timestamp_str.split(".")[0]
        return datetime.datetime.strptime(striped_time_str, fmt)
    except Exception as e:
        raise ValueError(f"Invalid timestamp string: {timestamp_str}") from e


def _parse_timestamp_to_seconds_since_start(timestamp_str, start_dt):
    diff = (_parse_timestamp_to_datetime(timestamp_str) - start_dt).total_seconds()
    return int(diff)


print("---- All operator IDs in DB ----")
conn = sqlite3.connect(metric_db_path)
cursor = conn.cursor()
cursor.execute("SELECT DISTINCT operator_id FROM metrics ORDER BY operator_id")
for row in cursor.fetchall():
    print(f"  {row[0]}")
conn.close()
print()


timeStampMap, metricValuesMap = load_metric_by_operator(
    OUTPUT_RATE, source_operator, metric_db_path
)
print("Source OutputRate timestamps:", timeStampMap)
print("Source OutputRate values:", metricValuesMap)
print()

timeStampMap, metricValuesMap = load_metric_by_operator(
    INPUT_RATE, sink_operator, metric_db_path
)
print("Sink InputRate timestamps:", timeStampMap)
print("Sink InputRate values:", metricValuesMap)
print()
 

print(f"----Per Batch Latency ({stateful_operator})----")
 
timeStampMap, metricValuesMap = load_metric_by_operator(
    FETCH_TIME, stateful_operator, metric_db_path
)
print("FetchTime timestamps:", timeStampMap)
print("FetchTime values:", metricValuesMap)
print()
 
timeStampMap, metricValuesMap = load_metric_by_operator(
    PROCESS_TIME, stateful_operator, metric_db_path
)
print("ProcessTime timestamps:", timeStampMap)
print("ProcessTime values:", metricValuesMap)
print()
 
timeStampMap, metricValuesMap = load_metric_by_operator(
    FLUSH_TIME, stateful_operator, metric_db_path
)
print("FlushTime timestamps:", timeStampMap)
print("FlushTime values:", metricValuesMap)
print()

TOTAL_BATCH_TIME = "Latency.TotalBatchTime"

timeStampMap, metricValuesMap = load_metric_by_operator(
    TOTAL_BATCH_TIME, stateful_operator, metric_db_path
)
print("TotalBatchTime timestamps:", timeStampMap)
print("TotalBatchTime values:", metricValuesMap)
