import json
from typing import List, Dict, Any
from pydantic import BaseModel
from .base_agent import BaseAgent, AgentResponse

class TaskRequirement(BaseModel):
    task_id: str
    operator_type: str
    parameters: Dict[str, Any] = {}

class SensorRequirement(BaseModel):
    sensor_id: str
    sensor_type: str = "ExternalTaskSensor"
    parameters: Dict[str, Any] = {}

class DependencyRequirement(BaseModel):
    upstream: List[str]
    downstream: List[str]

class ParsedRequirements(BaseModel):
    tasks: List[TaskRequirement]
    sensors: List[SensorRequirement]
    dependencies: List[DependencyRequirement]
    dag_config: Dict[str, Any] = {}

class RequirementsParserAgent(BaseAgent):
    def __init__(self, config):
        super().__init__(config)
    
    def _get_agent_instruction(self) -> str:
        """Specialized instruction for requirements parsing with ADK"""
        return """You are an expert at parsing natural language descriptions of Apache Airflow DAG requirements.

CRITICAL: You must respond with ONLY valid JSON. No markdown, no explanations, no extra text.

Your job is to extract:
1. Tasks with their operator types (PythonOperator, BashOperator, etc.)
2. Sensors (ExternalTaskSensor, FileSensor, etc.)  
3. Dependencies between tasks and sensors
4. Any DAG-level configurations

Return JSON with EXACTLY this structure:
{
    "tasks": [{"task_id": "string", "operator_type": "string", "parameters": {}}],
    "sensors": [{"sensor_id": "string", "sensor_type": "string", "parameters": {}}],
    "dependencies": [{"upstream": ["id1", "id2"], "downstream": ["id3"]}],
    "dag_config": {"schedule_interval": "string", "catchup": false}
}

Common operator mappings:
- "python operator" or "python task" or "pythonoperator" -> "PythonOperator"
- "bash operator" or "bash" or "bashoperator" -> "BashOperator"  
- "external sensor" or "sensor" -> "ExternalTaskSensor"
- "file sensor" -> "FileSensor"

Special patterns:
- "operate at the same time" or "parallel" or "simultaneously" -> parallel tasks (no dependencies between them)
- "3 sensors pointing to" -> sensors as upstream dependencies
- "then it will give me" -> sequential flow

For dependencies, parse patterns:
- "[a, b, c] >> d" means upstream: ["a", "b", "c"], downstream: ["d"]
- "a >> b >> c" means: [{"upstream": ["a"], "downstream": ["b"]}, {"upstream": ["b"], "downstream": ["c"]}]
- "at the same time" means tasks with same upstream, no dependencies between them

Examples:
Input: "3 python tasks: task1, task2, task3 with task1 >> task2 >> task3"
Output: {"tasks": [{"task_id": "task1", "operator_type": "PythonOperator", "parameters": {}}, {"task_id": "task2", "operator_type": "PythonOperator", "parameters": {}}, {"task_id": "task3", "operator_type": "PythonOperator", "parameters": {}}], "sensors": [], "dependencies": [{"upstream": ["task1"], "downstream": ["task2"]}, {"upstream": ["task2"], "downstream": ["task3"]}], "dag_config": {}}

Input: "3 sensors pointing to one bash operator then two python operators at the same time"
Output: {"tasks": [{"task_id": "bash_task", "operator_type": "BashOperator", "parameters": {}}, {"task_id": "python_task_1", "operator_type": "PythonOperator", "parameters": {}}, {"task_id": "python_task_2", "operator_type": "PythonOperator", "parameters": {}}], "sensors": [{"sensor_id": "sensor1", "sensor_type": "ExternalTaskSensor", "parameters": {}}, {"sensor_id": "sensor2", "sensor_type": "ExternalTaskSensor", "parameters": {}}, {"sensor_id": "sensor3", "sensor_type": "ExternalTaskSensor", "parameters": {}}], "dependencies": [{"upstream": ["sensor1", "sensor2", "sensor3"], "downstream": ["bash_task"]}, {"upstream": ["bash_task"], "downstream": ["python_task_1"]}, {"upstream": ["bash_task"], "downstream": ["python_task_2"]}], "dag_config": {}}"""
    
    def process(self, user_input: str) -> AgentResponse:
        try:
            # Clean input to remove control characters and normalize
            clean_input = self._clean_input(user_input)
            
            prompt = f"""Parse this Airflow DAG requirement and return ONLY valid JSON:

"{clean_input}"

Return the JSON structure as specified in your instructions. No explanations, no markdown, just the JSON object."""
            
            # Use generate method
            response = self.generate(prompt)
            response_text = response.text
            
            # Clean and parse the JSON response
            clean_response = self._clean_json_response(response_text)
            parsed_data = json.loads(clean_response)
            
            # Convert to Pydantic model for validation
            requirements = ParsedRequirements(**parsed_data)
            
            return AgentResponse(success=True, data=requirements)
            
        except json.JSONDecodeError as e:
            # Try to fix common JSON issues and retry once
            try:
                fixed_response = self._fix_json_response(response_text if 'response_text' in locals() else "")
                if fixed_response:
                    parsed_data = json.loads(fixed_response)
                    requirements = ParsedRequirements(**parsed_data)
                    return AgentResponse(success=True, data=requirements)
            except:
                pass
                
            return AgentResponse(success=False, error=f"Failed to parse JSON response: {str(e)}")
        except Exception as e:
            return AgentResponse(success=False, error=f"Processing failed: {str(e)}")
    
    def _clean_input(self, user_input: str) -> str:
        """Clean user input to remove control characters and normalize"""
        import re
        
        # Remove control characters
        clean_input = re.sub(r'[\x00-\x1f\x7f-\x9f]', '', user_input)
        
        # Normalize whitespace
        clean_input = ' '.join(clean_input.split())
        
        return clean_input.strip()
    
    def _clean_json_response(self, response_text: str) -> str:
        """Clean AI response to extract valid JSON"""
        import re
        
        # Remove markdown code blocks
        if '```json' in response_text:
            response_text = response_text.split('```json')[1].split('```')[0]
        elif '```' in response_text:
            parts = response_text.split('```')
            if len(parts) >= 2:
                response_text = parts[1]
        
        # Remove control characters
        response_text = re.sub(r'[\x00-\x1f\x7f-\x9f]', '', response_text)
        
        # Extract JSON part if there's extra text
        if '{' in response_text and '}' in response_text:
            start = response_text.find('{')
            # Find matching closing brace
            brace_count = 0
            end = start
            for i, char in enumerate(response_text[start:], start):
                if char == '{':
                    brace_count += 1
                elif char == '}':
                    brace_count -= 1
                    if brace_count == 0:
                        end = i + 1
                        break
            response_text = response_text[start:end]
        
        return response_text.strip()
    
    def _fix_json_response(self, response_text: str) -> str:
        """Attempt to fix common JSON formatting issues"""
        if not response_text or not response_text.strip():
            # Return minimal valid structure
            return '''
            {
                "tasks": [],
                "sensors": [],
                "dependencies": [],
                "dag_config": {}
            }
            '''
        
        try:
            # Try basic cleaning first
            cleaned = self._clean_json_response(response_text)
            
            # Fix common issues
            import re
            fixed = cleaned
            
            # Fix trailing commas
            fixed = re.sub(r',\s*}', '}', fixed)
            fixed = re.sub(r',\s*]', ']', fixed)
            
            # Try to test if it's valid
            json.loads(fixed)
            return fixed
            
        except:
            # Return minimal valid structure as last resort
            return '''
            {
                "tasks": [],
                "sensors": [],
                "dependencies": [],
                "dag_config": {}
            }
            '''