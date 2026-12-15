from airflow.sdk import dag, task 

@dag(
    dag_id='XCOMx_DAG_AUTO'
)

def xcoms_dag_auto(): 
    
    @task.python 
    def first_task () -> dict : 
        print ("Extracting data ... this is the first task !!!")   
        fetched_data = {"data" : [1,2,3,4]}
        return fetched_data 
    

    @task.python  
    def second_task (data:dict) : 
        print ("Transforming data ... this is the second task !!!")   
        arr = data['data']
        transormed_data = [e*2 for e in arr]
        result  = {"transformed_data" : transormed_data}
        return result


    @task.python 
    def third_task (data:dict) : 
        print ("Loading data ...  this is the third task !!!")  
        load_data = data
        return load_data 
        
    
    
    
    # define the first dependencies 
    
    first = first_task()
    second = second_task(first)
    third = third_task(second)
    
    # first >> second >> third # no need for this, airflow define the order itself
    
    
xcoms_dag_auto()