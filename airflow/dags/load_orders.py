from datetime import datetime
from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from cosmos import DbtDag, ProfileConfig, ExecutionConfig, DbtTaskGroup, ProjectConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping

# Dbt Configurations
DBT_PROJECT_PATH = "/opt/airflow/dags/dbt/dbt_snowflake_orders_stream"
DBT_EXECUTABLE_PATH = "/opt/airflow/dbt_venv/bin/dbt"

exec_config = ExecutionConfig( dbt_executable_path= DBT_EXECUTABLE_PATH )
 
profile_config = ProfileConfig(
    profile_name= 'dbt_orders',
    target_name='dev',
    profile_mapping= SnowflakeUserPasswordProfileMapping(
        conn_id="snowflake_conn",
        profile_args={
            "database":"ORDERS_STREAM",
            "schema": "CLEAN"
        }
    )
)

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

    orders_transform = DbtTaskGroup(
        group_id= "dbt_transform",
        project_config = ProjectConfig (DBT_PROJECT_PATH),
        profile_config = profile_config,
        execution_config= exec_config
    )
    
    load_orders() >> orders_transform