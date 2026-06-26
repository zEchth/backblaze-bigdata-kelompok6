import clickhouse_connect

client = clickhouse_connect.get_client(
    host="localhost",
    port=8123,
    username="admin",
    password="admin123",
    database="backblaze"
)