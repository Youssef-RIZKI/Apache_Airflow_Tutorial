from airflow.sdk import dag, task 
import os 


@dag(
    dag_id='second_orchestrator_dag'
)

def second_orchestrator_dag(): 
    
    @task.python 
    def first_task () : 
        print ("this is the first task !!!")   
        

    @task.python 
    def second_task () : 
        print ("this is the second task !!!")   



    @task.python 
    def third_task () : 
        print ("this is the third task !!!")   
        
        
        
    @task.python
    def report_dag_execution(**context): 
            ti = context['ti']
            with open('/opt/airflow/logs/data/first_dag_exec.txt', 'a') as f: 
                f.write(f'second_orchestrator_dag is successfuly executed at : {ti.run_id}  \n')
    
    
    
    # define the first dependencies 
    
    first = first_task()
    second = second_task()
    third = third_task()
    state = report_dag_execution()
    
    first >> second >> third >> state
    
    
second_orchestrator_dag()