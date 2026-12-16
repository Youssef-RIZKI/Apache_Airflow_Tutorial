from airflow.sdk import dag, task 
from pendulum import datetime
@dag(
    dag_id='DAG_Scheduling_preset',
    start_date = datetime(year=2026, month=12, day=10, tz='UTC'),
    schedule = '@daily',
    catchup = True,
    is_paused_upon_creation=False
)

def first_schedule_dag(): 
    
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
    
    
first_schedule_dag()