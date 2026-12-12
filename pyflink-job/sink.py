import base64
from http.client import IncompleteRead
from functools import partial
import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from pyflink.common import Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import KafkaRecordSerializationSchema, KafkaSink
from pyflink.datastream.data_stream import DataStreamSink
from pyflink.datastream.functions import MapFunction
from pyflink.java_gateway import get_gateway

from schema import FIELDS

TABLES = {"wiki_events", "wiki_metrics_1m"}
OUTPUT_TOPICS = {
    "wiki_events": "wiki-output-events",
    "wiki_metrics_1m": "wiki-output-minutes",
}
INSERT_RETRY_DELAYS = (1, 2, 4, 4, 4, 4, 4)
RETRYABLE_HTTP_STATUS = {408, 429, 502, 503, 504}


def encode_row(value: dict, table: str) -> str:
    row = {key: value[key] for key in FIELDS} if table == "wiki_events" else value
    return json.dumps(row, separators=(",", ":"), ensure_ascii=False)


def add_kafka_output(stream, table: str, bootstrap: str, input_topic: str) -> None:
    topic = OUTPUT_TOPICS[table]
    serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic(topic)
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    )
    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(serializer)
        .set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .set_transactional_id_prefix(f"wiki-{input_topic}-{topic}")
        .set_property("transaction.timeout.ms", "600000")
        .build()
    )
    encoded = stream.map(partial(encode_row, table=table), Types.STRING())
    encoded.name(f"encode-{topic}").uid(f"encode-{topic}")
    encoded.sink_to(sink).name(topic).uid(topic).set_parallelism(1)


class WriteRows(MapFunction):
    def __init__(self, table, database="wiki"):
        if table not in TABLES:
            raise ValueError("unknown ClickHouse table")
        self.table = table
        self.database = database
        self.protect_kpi = database == "wiki" and table == "wiki_metrics_1m"

    def open(self, runtime_context):
        base_url = os.environ["CLICKHOUSE_URL"].rstrip("/")
        user = os.environ["CLICKHOUSE_USER"]
        with open("/run/secrets/pyflink_clickhouse_password", encoding="utf-8") as password_file:
            password = password_file.read().strip()
        credentials = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
        self.headers = {"Authorization": f"Basic {credentials}", "Content-Type": "application/json"}
        insert = f"INSERT INTO {self.database}.{self.table}"
        if self.protect_kpi:
            insert += (
                " SELECT {incoming_wiki:String}, toDateTime64({incoming_minute:String}, 3, 'UTC'), "
                "{incoming_count:UInt64} "
                "WHERE NOT EXISTS (SELECT 1 FROM wiki.wiki_metrics_1m "
                "WHERE wiki = {incoming_wiki:String} "
                "AND window_start = toDateTime64({incoming_minute:String}, 3, 'UTC'))"
            )
        else:
            insert += " FORMAT JSONEachRow"
        self.url = f"{base_url}/?" + urlencode({"query": insert, "wait_end_of_query": 1})
        self.retries = runtime_context.get_metrics_group().counter("clickhouse_retries")

    def map(self, value):
        url = self.url
        if self.protect_kpi:
            url += "&" + urlencode(
                {
                    "param_incoming_wiki": value["wiki"],
                    "param_incoming_minute": value["window_start"],
                    "param_incoming_count": value["edit_count"],
                }
            )
            payload = b""
        else:
            payload = (encode_row(value, self.table) + "\n").encode()
        request = Request(url, data=payload, headers=self.headers, method="POST")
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
