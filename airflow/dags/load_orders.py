from datetime import datetime
from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

with DAG(
    dag_id="orders_stream",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    @task
    def load_orders(ds=None):
        print(f"load_orders: {ds}")
        hook = SnowflakeHook(snowflake_conn_id = 'snowflake_conn')
        query = f"""
            COPY INTO ORDERS_STREAM.RAW.ORDERS_RAW(payload, file_name)
            FROM (
                SELECT $1,METADATA$FILENAME
                FROM @ORDERS_STREAM.raw.S3_STAGE/orders/date={ds}/
            )
            FILE_FORMAT = (TYPE = JSON)
        """
        with hook.get_conn().cursor() as cursor:
            try:
                cursor.execute(query)
                result = cursor.fetchall()
                for row in result:
                    print(f'Result: {row}')
            finally:
                cursor.close()

    load_orders()