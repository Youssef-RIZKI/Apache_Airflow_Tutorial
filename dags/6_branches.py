from airflow.sdk import dag, task 

@dag(
    dag_id='branches_dag'
)

def branches_dag(): 
    
    @task.python 
    def extract_task (**context) : 
        print ("Extracting data ...!!!")   
        extracted_data = {
            'api_extracted_data' : [1,2,3] ,
            'db_extracted_data' : [4,5,6] ,
            's3_extracted_data' : [7,8,9], 
            'weekend_flag' : 'true' 
        }

        # push data 
        ti = context['ti']
        ti.xcom_push(key = 'extracted_data', value = extracted_data)
        
    @task.python 
    def transform_api_data_task (**context) : 
        print ("Transforming api data ...")
        ti = context['ti']
        data = ti.xcom_pull(task_ids = 'extract_task', key = 'extracted_data')['api_extracted_data']

        # transform data 
        data = [e*10 for e in data]
        
        ti.xcom_push( key = 'return_value', value = data)    



    @task.python 
    def transform_db_data_task (**context) : 
        print ("Transforming db data ...")
        ti = context['ti']
        data = ti.xcom_pull(task_ids = 'extract_task', key = 'extracted_data')['db_extracted_data']

        # transform data 
        data = [e*10 for e in data]
        
        ti.xcom_push( key = 'return_value', value = data)   
        


    @task.python 
    def transform_s3_data_task (**context) : 
        print ("Transforming s3 data ...")
        ti = context['ti']
        data = ti.xcom_pull(task_ids = 'extract_task', key = 'extracted_data')['s3_extracted_data']

        # transform data 
        data = [e*10 for e in data]
        
        ti.xcom_push( key = 'return_value', value = data)   
        
        
    # create the decider node 
    
    @task.branch 
    def decider_task (**context) -> str :      
        ti = context['ti']
        weekend_flag = ti.xcom_pull(task_ids = 'extract_task', key = 'extracted_data') ['weekend_flag']
        
        #return the task_id / 
        if weekend_flag == 'false' : 
            return 'load_task'
        else : 
            return 'no_load_task'
        
    @task.bash 
    def load_task (**context) : 
        print ("Loading data ...")   
        ti = context['ti']
        api_data = ti.xcom_pull(task_ids = 'transform_api_data_task', key = 'return_value')
        db_data = ti.xcom_pull(task_ids = 'transform_db_data_task', key = 'return_value')
        s3_data = ti.xcom_pull(task_ids = 'transform_s3_data_task', key = 'return_value')
        
        return f'echo api data : {api_data}, db data : {db_data}, s3 data : {s3_data}'
    

    @task.bash  
    def no_load_task (**context) : 
        print('No loading on weekends !!')
        return 'echo "no load task executed"'
    
    
    # defining the tasks dependencies 
    
    extract  = extract_task()
    transform_api = transform_api_data_task()
    transform_db = transform_db_data_task()
    transform_s3 = transform_s3_data_task()
    load = load_task()
    no_load = no_load_task()
    
    
    extract >> [transform_api, transform_s3, transform_db] >> decider_task() >> [load, no_load]
    
    
branches_dag()