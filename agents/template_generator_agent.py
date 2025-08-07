from typing import Dict, Any
from .base_agent import BaseAgent, AgentResponse
from .requirements_parser_agent import TaskRequirement, SensorRequirement
from .operator_registry import OperatorRegistry
from .web_resource_agent import WebResourceAgent

class TemplateGeneratorAgent(BaseAgent):
    def __init__(self, config):
        super().__init__(config)
        self.operator_registry = OperatorRegistry(config)
        self.web_agent = WebResourceAgent(config)
        
        # Keep robust fallback templates for all common operators
        self.fallback_templates = {
            "PythonOperator": """
{task_id} = PythonOperator(
    task_id='{task_id}',
    python_callable={python_callable},
    dag=dag
)""",
            "BashOperator": """
{task_id} = BashOperator(
    task_id='{task_id}',
    bash_command="{bash_command}",
    dag=dag
)"""
        }
        
        # Fallback templates for sensors
        self.sensor_fallback_templates = {
            "ExternalTaskSensor": """
{sensor_id} = ExternalTaskSensor(
    task_id='{sensor_id}',
    external_dag_id='{external_dag_id}',
    external_task_id='{external_task_id}',
    dag=dag
)""",
            "FileSensor": """
{sensor_id} = FileSensor(
    task_id='{sensor_id}',
    filepath='{filepath}',
    dag=dag
)"""
        }
    
    def process(self, tasks_and_sensors: Dict[str, Any]) -> AgentResponse:
        try:
            generated_code = []
            
            # Generate task code
            for task in tasks_and_sensors.get('tasks', []):
                code = self._generate_task_code(task)
                generated_code.append(code)
            
            # Generate sensor code
            for sensor in tasks_and_sensors.get('sensors', []):
                code = self._generate_sensor_code(sensor)
                generated_code.append(code)
            
            return AgentResponse(success=True, data=generated_code)
            
        except Exception as e:
            return AgentResponse(success=False, error=f"Error generating templates: {str(e)}")
    
    def _generate_task_code(self, task: TaskRequirement) -> str:
        # For problematic operators like BashOperator, use fallback templates first
        if task.operator_type in ["BashOperator"]:
            print(f"🔧 Using fallback template for problematic operator: {task.operator_type}")
            template = self.fallback_templates[task.operator_type]
            params = self._get_default_params(task)
            
            try:
                return template.format(task_id=task.task_id, **params)
            except KeyError as e:
                print(f"Fallback template formatting failed for {task.operator_type}: {e}")
        
        # First try to get template from operator registry
        operator_info = self.operator_registry.get_operator_info(task.operator_type)
        
        if operator_info and operator_info.get("template"):
            template = operator_info["template"]
            params = self._get_smart_params(task, operator_info)
            
            try:
                return template.format(task_id=task.task_id, **params)
            except KeyError as e:
                print(f"Template formatting failed for {task.operator_type}: {e}")
                # Fall through to dynamic generation
        
        # Try fallback templates
        if task.operator_type in self.fallback_templates:
            template = self.fallback_templates[task.operator_type]
            params = self._get_default_params(task)
            
            try:
                return template.format(task_id=task.task_id, **params)
            except KeyError:
                pass
        
        # Generate using web resources and AI
        return self._generate_web_based_operator(task)
    
    def _generate_sensor_code(self, sensor: SensorRequirement) -> str:
        # Try to get template from operator registry
        operator_info = self.operator_registry.get_operator_info(sensor.sensor_type)
        
        if operator_info and operator_info.get("template"):
            template = operator_info["template"]
            params = self._get_smart_sensor_params(sensor, operator_info)
            
            try:
                return template.format(sensor_id=sensor.sensor_id, **params)
            except KeyError as e:
                print(f"Sensor template formatting failed for {sensor.sensor_type}: {e}")
                # Fall through to fallback templates
        
        # Try fallback sensor templates
        if sensor.sensor_type in self.sensor_fallback_templates:
            template = self.sensor_fallback_templates[sensor.sensor_type]
            params = self._get_default_sensor_params(sensor)
            
            try:
                return template.format(sensor_id=sensor.sensor_id, **params)
            except KeyError as e:
                print(f"Sensor fallback template formatting failed: {e}")
                # Fall through to dynamic generation
        
        # Generate using web resources and AI
        return self._generate_web_based_sensor(sensor)
    
    def _get_default_params(self, task: TaskRequirement) -> Dict[str, Any]:
        defaults = {
            "PythonOperator": {
                "python_callable": f"lambda: print('Task {task.task_id} executed')"
            },
            "BashOperator": {
                "bash_command": f"echo 'Running task {task.task_id}'"
            }
        }
        
        # Merge with user parameters
        base_params = defaults.get(task.operator_type, {})
        base_params.update(task.parameters)
        return base_params
    
    def _get_default_sensor_params(self, sensor: SensorRequirement) -> Dict[str, Any]:
        defaults = {
            "ExternalTaskSensor": {
                "external_dag_id": f"upstream_dag_{sensor.sensor_id}",
                "external_task_id": "upstream_task"
            },
            "FileSensor": {
                "filepath": f"/path/to/{sensor.sensor_id}.trigger"
            }
        }
        
        base_params = defaults.get(sensor.sensor_type, {})
        base_params.update(sensor.parameters)
        return base_params
    
    def _get_smart_params(self, task: TaskRequirement, operator_info: Dict) -> Dict[str, Any]:
        """Generate smart parameters based on operator info and user input"""
        params = {}
        
        # Get key parameters from operator info
        key_params = operator_info.get("key_params", [])
        
        # Fill in user-provided parameters
        params.update(task.parameters)
        
        # Generate intelligent defaults for missing key parameters
        for param in key_params:
            if param not in params:
                params[param] = self._generate_default_param_value(param, task, operator_info)
        
        return params
    
    def _get_smart_sensor_params(self, sensor: SensorRequirement, operator_info: Dict) -> Dict[str, Any]:
        """Generate smart parameters for sensors"""
        params = {}
        
        key_params = operator_info.get("key_params", [])
        params.update(sensor.parameters)
        
        for param in key_params:
            if param not in params:
                params[param] = self._generate_default_sensor_param_value(param, sensor, operator_info)
        
        return params
    
    def _generate_default_param_value(self, param: str, task: TaskRequirement, operator_info: Dict) -> str:
        """Generate intelligent default values for parameters"""
        operator_type = task.operator_type
        
        # Common parameter mappings
        defaults = {
            "python_callable": f"lambda: print('Task {task.task_id} executed')",
            "bash_command": f"echo 'Running task {task.task_id}'",
            "endpoint": f"/{task.task_id}",
            "sql": f"SELECT 1 as {task.task_id}_result",
            "image": "python:3.9-slim",
            "command": f"echo 'Docker task {task.task_id}'",
            "to": "admin@example.com",
            "subject": f"Task {task.task_id} notification",
            "conn_id": "default_conn"
        }
        
        return defaults.get(param, f"'{task.task_id}_{param}'")
    
    def _generate_default_sensor_param_value(self, param: str, sensor: SensorRequirement, operator_info: Dict) -> str:
        """Generate intelligent default values for sensor parameters"""
        defaults = {
            "external_dag_id": f"upstream_dag_{sensor.sensor_id}",
            "external_task_id": "upstream_task",
            "filepath": f"/path/to/{sensor.sensor_id}.trigger",
            "bucket_name": "my-bucket",
            "bucket_key": f"{sensor.sensor_id}.trigger",
            "endpoint": f"/{sensor.sensor_id}/status",
            "timeout": "300",
            "poke_interval": "30"
        }
        
        return defaults.get(param, f"'{sensor.sensor_id}_{param}'")

    def _generate_web_based_operator(self, task: TaskRequirement) -> str:
        """Generate operator code using web resources and examples"""
        try:
            # First, try to get examples from web
            examples_result = self.web_agent._fetch_dag_examples(task.operator_type)
            
            if examples_result.success and examples_result.data:
                examples = examples_result.data.get("examples", [])
                if examples:
                    # Use the first example as a template
                    example = examples[0]
                    return self._adapt_example_to_task(example, task)
            
            # Fallback to AI generation with web context
            prompt = f"""
            Generate ONLY Python code for an Apache Airflow operator:
            - Task ID: {task.task_id}
            - Operator Type: {task.operator_type}
            - Parameters: {task.parameters}
            
            Return ONLY the Python operator instantiation code like:
            {task.task_id} = {task.operator_type}(
                task_id='{task.task_id}',
                # parameters here
                dag=dag
            )
            
            NO JSON, NO explanations, NO markdown - ONLY executable Python code.
            """
            
            response = self.generate(prompt)
            return self._clean_generated_code(response.text, task.task_id)
            
        except Exception as e:
            print(f"Web-based generation failed: {e}")
            # Ultimate fallback with proper parameters
            if task.operator_type == "BashOperator":
                return f"""
{task.task_id} = BashOperator(
    task_id='{task.task_id}',
    bash_command="echo 'Running task {task.task_id}'",
    dag=dag
)"""
            elif task.operator_type == "PythonOperator":
                return f"""
{task.task_id} = PythonOperator(
    task_id='{task.task_id}',
    python_callable=lambda: print('Task {task.task_id} executed'),
    dag=dag
)"""
            else:
                # Generic fallback
                return f"""
{task.task_id} = {task.operator_type}(
    task_id='{task.task_id}',
    dag=dag
)"""
    
    def _generate_web_based_sensor(self, sensor: SensorRequirement) -> str:
        """Generate sensor code using web resources"""
        try:
            examples_result = self.web_agent._fetch_dag_examples(sensor.sensor_type)
            
            if examples_result.success and examples_result.data:
                examples = examples_result.data.get("examples", [])
                if examples:
                    example = examples[0]
                    return self._adapt_example_to_sensor(example, sensor)
            
            prompt = f"""
            Generate ONLY Python code for an Apache Airflow sensor:
            - Sensor ID: {sensor.sensor_id}
            - Sensor Type: {sensor.sensor_type}
            - Parameters: {sensor.parameters}
            
            Return ONLY the Python sensor instantiation code like:
            {sensor.sensor_id} = {sensor.sensor_type}(
                task_id='{sensor.sensor_id}',
                # parameters here
                dag=dag
            )
            
            NO JSON, NO explanations, NO markdown - ONLY executable Python code.
            """
            
            response = self.generate(prompt)
            return self._clean_generated_code(response.text, sensor.sensor_id)
            
        except Exception as e:
            print(f"Web-based sensor generation failed: {e}")
            return f"""
{sensor.sensor_id} = {sensor.sensor_type}(
    task_id='{sensor.sensor_id}',
    dag=dag
)"""
    
    def _adapt_example_to_task(self, example: Dict, task: TaskRequirement) -> str:
        """Adapt a web example to the specific task"""
        example_code = example.get("code", "")
        
        # Use AI to adapt the example
        prompt = f"""
        Adapt this Airflow example code to create a task with:
        - Task ID: {task.task_id}
        - Operator Type: {task.operator_type}
        - Parameters: {task.parameters}
        
        Example code:
        {example_code}
        
        Return the adapted code maintaining the same structure and best practices.
        """
        
        try:
            response = self.generate(prompt)
            return self._clean_generated_code(response.text, task.task_id)
        except:
            return example_code.replace("example_task", task.task_id)
    
    def _adapt_example_to_sensor(self, example: Dict, sensor: SensorRequirement) -> str:
        """Adapt a web example to the specific sensor"""
        example_code = example.get("code", "")
        
        prompt = f"""
        Adapt this Airflow sensor example to create a sensor with:
        - Sensor ID: {sensor.sensor_id}
        - Sensor Type: {sensor.sensor_type}
        - Parameters: {sensor.parameters}
        
        Example code:
        {example_code}
        
        Return the adapted code with the correct sensor ID and parameters.
        """
        
        try:
            response = self.generate(prompt)
            return self._clean_generated_code(response.text, sensor.sensor_id)
        except:
            return example_code.replace("example_sensor", sensor.sensor_id)
    
    def _clean_generated_code(self, code: str, task_id: str) -> str:
        """Clean up generated code and ensure it's properly formatted Python"""
        # Remove markdown formatting if present
        if "```python" in code:
            code = code.split("```python")[1].split("```")[0]
        elif "```" in code:
            code = code.split("```")[1]
        
        # Remove any JSON content that might have leaked through
        lines = code.strip().split('\n')
        cleaned_lines = []
        skip_json = False
        
        for line in lines:
            line_stripped = line.strip()
            
            # Skip JSON blocks
            if line_stripped.startswith('json') or line_stripped.startswith('{'):
                skip_json = True
                continue
            if skip_json and line_stripped.endswith('}'):
                skip_json = False
                continue
            if skip_json:
                continue
                
            # Only include lines that look like Python code
            if line_stripped and self._is_python_line(line_stripped):
                cleaned_lines.append(line)
        
        result = '\n'.join(cleaned_lines).strip()
        
        # Fix common quote escaping issues in generated code
        result = self._fix_quote_escaping(result)
        
        # Validate that we have some Python code
        if not result or not self._contains_operator_definition(result, task_id):
            # Fallback to basic template if cleaning removed everything
            return f"""
{task_id} = PythonOperator(
    task_id='{task_id}',
    python_callable=lambda: print('Task {task_id} executed'),
    dag=dag
)""".strip()
        
        return result
    
    def _is_python_line(self, line: str) -> bool:
        """Check if a line looks like valid Python code"""
        line = line.strip()
        
        # Skip empty lines
        if not line:
            return True
            
        # Skip obvious JSON
        if line.startswith(('"', 'json', '{', '}', '[')):
            return False
            
        # Accept Python-like lines
        python_patterns = ['=', 'import', 'from', 'def', 'class', 'if', 'for', 'while', 'try', '#']
        return any(pattern in line for pattern in python_patterns) or line.endswith((',', ')', ':'))
    
    def _fix_quote_escaping(self, code: str) -> str:
        """Fix common quote escaping issues in generated operator code"""
        import re
        
        # Fix bash_command with conflicting quotes: bash_command='echo 'text'' -> bash_command="echo 'text'"
        code = re.sub(r"bash_command='([^']*)'([^']*)'([^']*)'", r'bash_command="\1\'\2\'\3"', code)
        
        # More general fix for parameters with conflicting single quotes
        code = re.sub(r"(\w+)='([^']*)'([^']*)'([^']*)'", r'\1="\2\'\3\'\4"', code)
        
        return code
    
    def _contains_operator_definition(self, code: str, task_id: str) -> bool:
        """Check if code contains a valid operator definition"""
        return task_id in code and ('=' in code or 'Operator(' in code)