from airflow.sdk import dag, task 

@dag(
    dag_id='XCOMx_DAG_manual'
)

def xcoms_dag_manual(): 
    
    @task.python 
    def first_task (**kwargs) -> None: 
        print ("Task 1: Extracting data ...")
        fetched_data = {"data" : [1,2,3,4]}
        
        print("pushin data to the XCOMS ...")
        ti = kwargs['ti']   
        ti.xcom_push (key = 'extracted_data', value = fetched_data)
    

    @task.python  
    def second_task (**kwargs) : 
        
        print ("Task 2 : Pulling data from the XCOMs !!!")
        ti = kwargs['ti']
        print ("Transforming data ... this is the second task !!!")   
        data = ti.xcom_pull(task_ids = 'first_task', key= 'extracted_data')['data']
        transformed_data = data * 2
        
        print ("Task 2 : pushing transformed data into the XCOMs ...")
        transformed_data = {'transformed_data' : transformed_data}
        ti.xcom_push(key = 'transformed_data', value = transformed_data)    
        


    @task.python 
    def third_task (**kwargs) : 
        
        ti = kwargs['ti']
        #pull data from xcom
        print ("Task 3 : Pulling data from the XCOMs !!!")
        data = ti.xcom_pull(task_ids = 'second_task', key = 'transformed_data')['transformed_data']
        
        # separate even data from odd 
        print ("Loading data ...!!!") 
        even_data = [e for e in data if e%2==0 ] 
        odd_data = [e for e in data if e%2==1 ] 
        
        # create dictionaries to push 
        even_result = {'even' : even_data}
        odd_result = {'odd' : odd_data}
        
        #push dicts to xcom
        print("Loading data ...")
        ti.xcom_push(key='even_result', value = even_result)
        ti.xcom_push(key='odd_result', value = odd_result)
    
    
    
    # define the first dependencies 
    
    first = first_task()
    second = second_task()
    third = third_task()
    
    first >> second >> third 
    
    
xcoms_dag_manual()