from airflow.sdk import dag, task 
from pendulum import datetime
# from airflow.timetables.interval import CronDataIntervalTimetable

@dag(
    dag_id = 'DAG_INCREMENTAL_LOADING',
    start_date = datetime(year = 2026, month=12, day=16, tz= 'UTC'),
    end_date = datetime(year = 2026, month=12, day=17, tz= 'UTC'),
    schedule = '*/1 * * * MON-FRI',
    is_paused_upon_creation = False,
    catchup = False
)

def incremetal_load_dag(): 

    @task.python    
    def incremental_data_fetch_python (**kwargs): 
        date_interval_start = kwargs['data_interval_start']
        date_interval_end = kwargs['data_interval_end']
        print(f'Fetching data from {date_interval_start} to {date_interval_end} ...')
        
    @task.bash        
    def incremental_data_fetch_bash ():     
        return 'echo " fetching data  from {{data_interval_start}} to {{data_interval_end}} ..."'
    
    
    incremental_data_fetch_python() >> incremental_data_fetch_bash()
    
incremetal_load_dag()