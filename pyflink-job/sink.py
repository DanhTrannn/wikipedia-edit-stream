import base64
from http.client import IncompleteRead
import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from pyflink.datastream.data_stream import DataStreamSink
from pyflink.datastream.functions import MapFunction
from pyflink.java_gateway import get_gateway

from schema import FIELDS

TABLES = {"wiki_events", "wiki_metrics_1m"}
INSERT_RETRY_DELAYS = (1, 2, 4, 4, 4, 4, 4)
RETRYABLE_HTTP_STATUS = {408, 429, 502, 503, 504}


def encode_row(value: dict, table: str) -> str:
    row = {key: value[key] for key in FIELDS} if table == "wiki_events" else value
    return json.dumps(row, separators=(",", ":"), ensure_ascii=False)


class WriteRows(MapFunction):
    def __init__(self, table, database="smoke"):
        if table not in TABLES:
            raise ValueError("unknown ClickHouse table")
        self.table = table
        self.database = database

    def open(self, runtime_context):
        base_url = os.environ["CLICKHOUSE_URL"].rstrip("/")
        user = os.environ["CLICKHOUSE_USER"]
        with open("/run/secrets/pyflink_clickhouse_password", encoding="utf-8") as password_file:
            password = password_file.read().strip()
        credentials = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
        self.headers = {"Authorization": f"Basic {credentials}", "Content-Type": "application/json"}
        self.url = f"{base_url}/?" + urlencode(
            {
                "query": f"INSERT INTO {self.database}.{self.table} FORMAT JSONEachRow",
                "wait_end_of_query": 1,
            }
        )
        self.retries = runtime_context.get_metrics_group().counter("clickhouse_retries")

    def map(self, value):
        payload = (encode_row(value, self.table) + "\n").encode()
        request = Request(self.url, data=payload, headers=self.headers, method="POST")
        for delay in (*INSERT_RETRY_DELAYS, None):
            try:
                with urlopen(request, timeout=5) as response:
                    response.read()
                return value
            except HTTPError as error:
                code = error.headers.get("X-ClickHouse-Exception-Code", "")
                diagnostic = f"HTTP {error.code}"
                if code.isascii() and code.isdecimal():
                    diagnostic += f", ClickHouse code {code}"
                error.close()
                if error.code not in RETRYABLE_HTTP_STATUS:
                    raise RuntimeError(
                        f"ClickHouse {self.table} insert rejected ({diagnostic})"
                    ) from None
            except (URLError, ConnectionError, TimeoutError, IncompleteRead) as error:
                diagnostic = type(error).__name__
            if delay is None:
                raise RuntimeError(
                    f"ClickHouse {self.table} insert retries exhausted ({diagnostic})"
                )
            self.retries.inc()
            time.sleep(delay)


def add_discarding_sink(stream, name):
    jvm = get_gateway().jvm
    sink = jvm.org.apache.flink.streaming.api.functions.sink.DiscardingSink()
    return DataStreamSink(stream._j_data_stream.addSink(sink)).name(name).uid(name)
