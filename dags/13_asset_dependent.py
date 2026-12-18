from airflow.sdk import task,asset,dag
from pendulum import datetime
from datetime import datetime
import os 
from dag_13_asset import fetch_data


@asset(
    schedule = fetch_data,
    name = 'process_data',
    # this is optional but good to include for clarity 
    uri = '/opt/airflow/logs/data/processed_data.txt'
)

def process_data(self):  # self allows asset parameters access   
    # Ensure the directory exists 
        # create the directory if not exits, else do not raise the OSError(exits_ok = False)
    os.makedirs(name=os.path.dirname(self.uri),exist_ok=True) 
    # simulate data fetching bu writing to a file 
    with open(self.uri,'w' ) as f:
        f.write(f'Data processed successfully at {datetime.now()} !!')
        print(f'processed data is pushed to the file : {self.uri}')