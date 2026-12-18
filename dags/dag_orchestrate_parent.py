# from dag_orchestrate_1 import first_orchestrator_dag
# from dag_orchestrate_2 import second_orchestrator_dag
from airflow.sdk import dag, task 
from airflow.operators.trigger_dagrun import  TriggerDagRunOperator
# define the parent dag 
@dag(
    dag_id='parent_orchestrator_dag',
    
)

def parent_orchestrator_dag(): 
    
    #define the parent dag tasks 
    
    ### BAD PRACTICE
    
    # # first task (call the first dag)
    # @task 
    # def first_orchestrator_task():
    #     first_orchestrator_dag()
        
    # # second task : call the second dag 
    # @task 
    # def second_orchestrator_task():
    #     second_orchestrator_dag()
    
    # GOOD PRACTICE (USE TriggerDagRunOperator)
        
    trigger_1_dag = TriggerDagRunOperator(
        task_id = 'Run_first_dag',
        trigger_dag_id = 'first_orchestrator_dag',
        wait_for_completion = True 
    )
    
    
    trigger_2_dag = TriggerDagRunOperator(
        task_id = 'Run_second_dag',
        trigger_dag_id = 'second_orchestrator_dag',
        wait_for_completion = True 
    )

    trigger_1_dag >> trigger_2_dag 
    
    
# Instatiating the DAG 
parent_orchestrator_dag()