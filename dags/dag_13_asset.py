from airflow.sdk import task,asset,dag
from pendulum import datetime
from datetime import datetime
import os 


@asset(
    schedule = '*/1 * * * *',
    name = 'fetch_data',
    # this is optional but good to include for clarity 
    uri = '/opt/airflow/logs/data/ingested_data.txt'
)

def fetch_data(self):  # self allows asset parameters access   
    # Ensure the directory exists 
        # create the directory if not exits, else do not raise the OSError(exits_ok = False)
    os.makedirs(name=os.path.dirname(self.uri),exist_ok=True) 
    # simulate data fetching bu writing to a file 
    with open(self.uri,'w' ) as f:
        f.write(f'Data fetched successfully at {datetime.now()} !!')
        print(f'data written to file : {self.uri}')