from airflow.sdk import dag, task 
from pendulum import datetime
from airflow.timetables.events import EventsTimetable



special_dates = EventsTimetable(
                    event_dates = [
                        datetime(year = 2026 , month = 12, day =1, tz= 'UTC'),
                        datetime(year = 2026 , month = 12, day =15, tz= 'UTC'),
                        datetime(year = 2026 , month = 12, day =21, tz= 'UTC'),
                        datetime(year = 2026 , month = 12, day =25, tz= 'UTC'),
                    ] 
                )

@dag(
    dag_id = 'DAG_special_schedule',
    start_date = datetime(year = 2026, month=12, day=1, tz= 'UTC'),
    end_date = datetime(year = 2026, month=12, day=30, tz= 'UTC'),
    schedule = special_dates,
    is_paused_upon_creation = False,
    catchup = True
)

def specpial_schedule_dag(): 
    
    @task.python 
    def first_task (**kwargs) :
        execution_date = kwargs['logical_date'] 
        print (f"Running this task on {execution_date}")   
           
    # define the first dependencies 
    
    first = first_task()

    first 
    
    
specpial_schedule_dag()