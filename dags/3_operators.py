from airflow.sdk import dag, task 
from airflow.operators.bash import BashOperator

@dag(
    dag_id='operators_dag'
)

def operators_dag(): 
    
    @task.python 
    def first_task () : 
        print ("this is the first task !!!")   
        

    @task.python 
    def second_task () : 
        print ("this is the second task !!!")   


    # the old way to define a task with a bash operator 
    @task.bash 
    def bash_task_modern() -> str : 
        return "echo 'hello from the bash operator'"
    
    # the old way to define a task with a bash operator 
    bash_task_o = BashOperator(
        task_id = 'bash_operator_old',
        bash_command = 'echo "hello from old bash operator"'
        
    )
    # define the first dependencies 
     
    first = first_task()
    second = second_task()
    bash_task_m = bash_task_modern()
    
    first >> second >> bash_task_m >> bash_task_o
    
    
operators_dag()