from airflow import DAG
from airflow.sdk import task
from airflow.providers.standard.operators.python import PythonOperator
import requests
import pandas as pd
import json
from datetime import datetime, timedelta

# Request URL
url = 'https://raw.githubusercontent.com/airscholar/ApacheFlink-SalesAnalytics/main/output/new-output.csv'

default_args = {
    'owner': 'ApacheAirflow_on_Kubernetes',
    'start_date': datetime(2026, 8, 1),
    'catchup': False
}

dag = DAG(
    'fetch_and_preview',
    default_args = default_args,
    schedule=timedelta(days=1)
)

def fetch_and_preview():

    @task(task_id='get_data', dag=dag)
    def get_data() -> str:

        # CSV content file
        # Electronics,2039.9299,5
        # Fashion,159.97,2
        # Gadgets,41.47,2
        # Home,89.93,3
        # Kitchen,79.99,1
        # Office,37.98,1
        # Sports,74.96,2
        # Tools,75.98,2
        # Widgets,48.949997,2

        # Fetch data from URL
        response = requests.get(url)
    
        if response.status_code != 200:
            raise Exception(f'Failed to get data, HTTP status code: {response.status_code}')

        # Read csv data
        df = pd.read_csv(url, header=None, names=['Category', 'Price', 'Quantity'])
        
        # Convert DataFrame to Json string from XCOM (to send data between different tasks)
        json_data = df.to_json(orient='records')

        # Push data using xcom_push
        # kwargs['ti'].xcom_push(key='data', value=json_data)

        return json_data

    @task(task_id='preview_data', dag=dag)
    def preview_data(json_data: str) -> None:

        # Return data from previous task get_data
        # output_data = kwargs['ti'].xcom_pull(key='data', task_ids='get_data')
        # print(output_data)
        # if output_data:
        #    output_data = json.loads(output_data)
        # else:
        #    raise ValueError('No data received from XCom')
    
        # Create DF from JSON data
        df = pd.DataFrame(pd.read_json(json_data, orient='records'))
    
        # Compute total sales
        df['Total'] = df['Price'] * df['Quantity']
    
        # Group By (as_index False create a new index columns forech one record returned by GroupBy DML but not use Category for that information)
        df = (df.groupby('Category', as_index=False)
                .agg({'Quantity': 'sum', 'Total': 'sum'}))
    
        # Sort by Total sales
        df = df.sort_values(by='Total', ascending=False)
    
        # Print first 20 rows
        print(df[['Category', 'Total']].head(20))

    # Using TaskFlow API,
    # 1. It´s not necessary instantiate PythonOperator manually for each functon
    # 2. Not necessary to use dependency as >>
    preview_data(get_data())

# Invoke function for fetching and preview data
fetch_and_preview()

# get_data_from_url = PythonOperator(
#    task_id='get_data',
#    python_callable=get_data,
#    dag=dag
# )
    
# preview_data_from_url = PythonOperator(
#    task_id='preview_data',
#    python_callable=preview_data,
#    dag=dag
# )
    
# get_data_from_url >> preview_data_from_url