from airflow.sdk import dag, task 
from pendulum import datetime, duration
from airflow.timetables.trigger import DeltaTriggerTimetable

@dag(
    dag_id='DAG_Scheduling_DELTA_',
    start_date = datetime(year=2026, month=12, day=1, tz='UTC'),
    end_date = datetime(year=2026, month=12, day=30, tz='UTC'),
    schedule = DeltaTriggerTimetable(duration(days=3)), 
    catchup = True,
    is_paused_upon_creation=True
)

def delta_schedule_dag(): 
    
    @task.python 
    def first_task () : 
        print ("this is the first task !!!")   
        
    @task.python 
    def second_task () : 
        print ("this is the second task !!!")   

    @task.python 
    def third_task () : 
        print ("this is the third task !!!")   
    
    # define the first dependencies 
    
    first = first_task()
    second = second_task()
    third = third_task()
    
    first >> second >> third 
       
delta_schedule_dag()