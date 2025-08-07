# Airflow DAG Generator

An AI-powered system that generates Apache Airflow DAG files from natural language descriptions using Google's Generative AI.

## Features

- **Natural Language Processing**: Describe your DAG requirements in plain English
- **Multi-Agent Architecture**: Specialized agents handle different aspects of DAG generation
- **Operator Support**: Supports PythonOperator, BashOperator, ExternalTaskSensor, FileSensor, and more
- **Dependency Management**: Automatically handles task dependencies and validates for cycles
- **Code Generation**: Produces clean, executable Airflow DAG Python files

## Architecture

The system uses 6 specialized agents:

1. **DAG Orchestrator**: Coordinates the entire process
2. **Requirements Parser Agent**: Extracts tasks, operators, and dependencies from natural language
3. **Dependency Graph Builder Agent**: Creates and validates dependency structures
4. **Template Generator Agent**: Generates operator-specific code templates
5. **DAG Structure Agent**: Creates DAG boilerplate and configuration
6. **Code Assembly Agent**: Combines components into final Python file

## Setup

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Set up Google API key:
```bash
export GOOGLE_API_KEY='your-google-api-key-here'
```

## Usage

### Basic Usage

```python
from dag_orchestrator import DAGOrchestrator
from config import Config

config = Config()
orchestrator = DAGOrchestrator(config)

user_input = """
Airflow I want to build a task that has 3 tasks and 3 external sensors. 
It will be like [sensor1, sensor2, sensor3] >> task1 >> task2 >> task3. 
The tasks will each be a template of the python operator.
"""

result = orchestrator.generate_dag(
    user_input=user_input,
    output_file="my_dag.py"
)

if result.success:
    print("DAG generated successfully!")
    print(result.data['dag_code'])
else:
    print(f"Error: {result.error}")
```

### Command Line Usage

Run the example:
```bash
python main.py
```

Interactive mode:
```bash
python main.py --interactive
```

### Example Input

```
"Airflow I want to build a task that has 3 tasks and 3 external sensors. 
It will be like [sensor1, sensor2, sensor3] >> task1 >> task2 >> task3. 
The tasks will each be a template of the python operator."
```

### Example Output

```python
# Generated Airflow DAG

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

# DAG definition
dag = DAG(
    'generated_dag',
    default_args=default_args,
    description='Auto-generated DAG',
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
    tags=['generated']
)

# Task and sensor definitions
sensor1 = ExternalTaskSensor(
    task_id='sensor1',
    external_dag_id='upstream_dag_sensor1',
    external_task_id='upstream_task',
    dag=dag
)

sensor2 = ExternalTaskSensor(
    task_id='sensor2',
    external_dag_id='upstream_dag_sensor2',
    external_task_id='upstream_task',
    dag=dag
)

sensor3 = ExternalTaskSensor(
    task_id='sensor3',
    external_dag_id='upstream_dag_sensor3',
    external_task_id='upstream_task',
    dag=dag
)

task1 = PythonOperator(
    task_id='task1',
    python_callable=lambda: print('Task task1 executed'),
    dag=dag
)

task2 = PythonOperator(
    task_id='task2',
    python_callable=lambda: print('Task task2 executed'),
    dag=dag
)

task3 = PythonOperator(
    task_id='task3',
    python_callable=lambda: print('Task task3 executed'),
    dag=dag
)

# Task dependencies
[sensor1, sensor2, sensor3] >> task1
task1 >> task2
task2 >> task3
```

## Configuration

Environment variables:
- `GOOGLE_API_KEY`: Required Google Generative AI API key

Configuration options in `config.py`:
- `model_name`: Gemini model to use (default: 'gemini-1.5-pro')
- `temperature`: Response randomness (default: 0.1)
- `max_output_tokens`: Maximum response length (default: 8192)

## Supported Operators

- PythonOperator
- BashOperator  
- ExternalTaskSensor
- FileSensor
- EmailOperator
- DummyOperator
- SQLOperator

The system can also generate custom operators using AI when predefined templates aren't available.

## Error Handling

The system includes comprehensive error handling for:
- Invalid natural language input
- Circular dependencies
- Missing operator types
- Code generation failures
- API connectivity issues

Each agent returns structured responses with success/failure status and detailed error messages.