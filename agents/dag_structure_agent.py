from datetime import datetime, timedelta
from typing import Dict, Any, List
from .base_agent import BaseAgent, AgentResponse
from .requirements_parser_agent import ParsedRequirements
from .operator_registry import OperatorRegistry
from .web_resource_agent import WebResourceAgent

class DAGStructureAgent(BaseAgent):
    def __init__(self, config):
        super().__init__(config)
        self.operator_registry = OperatorRegistry(config)
        self.web_agent = WebResourceAgent(config)
    
    def process(self, requirements: ParsedRequirements) -> AgentResponse:
        try:
            dag_config = requirements.dag_config
            
            # Extract DAG metadata
            dag_id = dag_config.get('dag_id', 'generated_dag')
            description = dag_config.get('description', 'Auto-generated DAG')
            schedule_interval = dag_config.get('schedule_interval', '@daily')
            catchup = dag_config.get('catchup', False)
            max_active_runs = dag_config.get('max_active_runs', 1)
            tags = dag_config.get('tags', ['generated'])
            
            # Generate imports
            imports = self._generate_imports(requirements)
            
            # Generate default args
            default_args = self._generate_default_args(dag_config)
            
            # Generate DAG definition
            dag_definition = self._generate_dag_definition(
                dag_id, description, schedule_interval, catchup, max_active_runs, tags
            )
            
            structure = {
                'imports': imports,
                'default_args': default_args,
                'dag_definition': dag_definition,
                'dag_id': dag_id
            }
            
            return AgentResponse(success=True, data=structure)
            
        except Exception as e:
            return AgentResponse(success=False, error=f"Error generating DAG structure: {str(e)}")
    
    def _generate_imports(self, requirements: ParsedRequirements) -> List[str]:
        imports = [
            "from datetime import datetime, timedelta",
            "from airflow import DAG"
        ]
        
        # Add operator imports based on requirements
        operator_types = set()
        
        for task in requirements.tasks:
            operator_types.add(task.operator_type)
        
        for sensor in requirements.sensors:
            operator_types.add(sensor.sensor_type)
        
        # Generate dynamic imports using operator registry
        for op_type in operator_types:
            import_statement = self._get_operator_import(op_type)
            if import_statement and import_statement not in imports:
                imports.append(import_statement)
        
        return imports
    
    def _get_operator_import(self, operator_type: str) -> str:
        """Get dynamic import statement for an operator"""
        # First try operator registry
        operator_info = self.operator_registry.get_operator_info(operator_type)
        
        if operator_info and operator_info.get("import_path"):
            import_path = operator_info["import_path"]
            # Convert import path to import statement
            parts = import_path.split('.')
            module_path = '.'.join(parts[:-1])
            class_name = parts[-1]
            return f"from {module_path} import {class_name}"
        
        # Fallback to common patterns and web search
        return self._generate_import_from_web(operator_type)
    
    def _generate_default_args(self, dag_config: Dict[str, Any]) -> str:
        # Get intelligent defaults based on best practices
        default_args = self._get_intelligent_default_args(dag_config)
        
        # Build the default_args code
        args_lines = []
        args_lines.append("default_args = {")
        
        for key, value in default_args.items():
            if isinstance(value, str) and not any(value.startswith(prefix) for prefix in ['datetime', 'timedelta', 'Variable']):
                args_lines.append(f"    '{key}': '{value}',")
            else:
                args_lines.append(f"    '{key}': {value},")
        
        args_lines.append("}")
        
        return '\n'.join(args_lines)
    
    def _get_intelligent_default_args(self, dag_config: Dict[str, Any]) -> Dict[str, Any]:
        """Generate intelligent default args based on best practices and web patterns"""
        
        # Base defaults from web best practices
        defaults = {
            'owner': dag_config.get('owner', 'data_team'),
            'depends_on_past': dag_config.get('depends_on_past', False),
            'start_date': self._get_intelligent_start_date(dag_config),
            'email_on_failure': dag_config.get('email_on_failure', True),
            'email_on_retry': dag_config.get('email_on_retry', False),
            'retries': dag_config.get('retries', 2),
            'retry_delay': dag_config.get('retry_delay', 'timedelta(minutes=5)'),
            'catchup': dag_config.get('catchup', False)
        }
        
        # Add email configuration if email notifications are enabled
        if defaults['email_on_failure'] or defaults['email_on_retry']:
            email = dag_config.get('email', ['admin@company.com'])
            if email:
                defaults['email'] = email
        
        # Add additional best practice parameters
        max_active_runs = dag_config.get('max_active_runs')
        if max_active_runs:
            defaults['max_active_runs'] = max_active_runs
        
        # Environment-specific configurations
        execution_timeout = dag_config.get('execution_timeout')
        if execution_timeout:
            defaults['execution_timeout'] = f"timedelta(hours={execution_timeout})"
        
        return defaults
    
    def _get_intelligent_start_date(self, dag_config: Dict[str, Any]) -> str:
        """Generate intelligent start date based on current best practices"""
        start_date = dag_config.get('start_date')
        
        if start_date:
            if isinstance(start_date, str):
                if start_date.startswith('datetime'):
                    return start_date
                else:
                    # Try to parse different date formats
                    try:
                        # Common formats to try
                        formats = ['%Y-%m-%d', '%Y-%m-%d %H:%M:%S', '%m/%d/%Y']
                        for fmt in formats:
                            try:
                                parsed_date = datetime.strptime(start_date, fmt)
                                return f"datetime({parsed_date.year}, {parsed_date.month}, {parsed_date.day})"
                            except:
                                continue
                        
                        # If parsing fails, use as ISO format
                        return f"datetime.fromisoformat('{start_date}')"
                    except:
                        return f"datetime.fromisoformat('{start_date}')"
            else:
                return str(start_date)
        else:
            # Use best practice: recent date that makes sense for the DAG
            current_year = datetime.now().year
            return f"datetime({current_year}, 1, 1)"
    
    def _generate_dag_definition(self, dag_id: str, description: str, 
                                schedule_interval: str, catchup: bool, 
                                max_active_runs: int, tags: List[str]) -> str:
        
        tags_str = str(tags) if tags else "[]"
        
        dag_def = f"""
dag = DAG(
    '{dag_id}',
    default_args=default_args,
    description='{description}',
    schedule_interval='{schedule_interval}',
    catchup={catchup},
    max_active_runs={max_active_runs},
    tags={tags_str}
)"""
        
        return dag_def.strip()
    
    def _generate_import_from_web(self, operator_type: str) -> str:
        """Generate import statement using web resources"""
        try:
            # Use web agent to find import information
            template_result = self.web_agent._fetch_operator_template(operator_type)
            
            if template_result.success and template_result.data:
                template_data = template_result.data
                import_path = template_data.get("import_path", "")
                
                if import_path:
                    parts = import_path.split('.')
                    if len(parts) > 1:
                        module_path = '.'.join(parts[:-1])
                        class_name = parts[-1]
                        return f"from {module_path} import {class_name}"
            
            # Use AI to generate import based on operator name
            prompt = f"""
            What is the correct import statement for the {operator_type} in Apache Airflow?
            
            Consider:
            - Core operators (airflow.operators.*)
            - Provider operators (airflow.providers.*)
            - Sensors (airflow.sensors.*)
            
            Return only the import statement in the format:
            from module.path import OperatorName
            """
            
            response = self.generate(prompt)
            import_line = self._extract_import_from_response(response.text)
            
            if import_line:
                return import_line
                
        except Exception as e:
            print(f"Web import generation failed for {operator_type}: {e}")
        
        # Ultimate fallback - guess based on naming patterns
        return self._guess_import_statement(operator_type)
    
    def _extract_import_from_response(self, response_text: str) -> str:
        """Extract import statement from AI response"""
        lines = response_text.strip().split('\n')
        
        for line in lines:
            line = line.strip()
            if line.startswith('from ') and ' import ' in line:
                return line
        
        return ""
    
    def _guess_import_statement(self, operator_type: str) -> str:
        """Guess import statement based on naming patterns"""
        operator_lower = operator_type.lower()
        
        # Common patterns
        if 'sensor' in operator_lower:
            if 'external' in operator_lower:
                return f"from airflow.sensors.external_task import {operator_type}"
            elif 'file' in operator_lower:
                return f"from airflow.sensors.filesystem import {operator_type}"
            elif 's3' in operator_lower:
                return f"from airflow.providers.amazon.aws.sensors.s3 import {operator_type}"
            else:
                return f"from airflow.sensors import {operator_type}"
        
        elif 'python' in operator_lower:
            return f"from airflow.operators.python import {operator_type}"
        elif 'bash' in operator_lower:
            return f"from airflow.operators.bash import {operator_type}"
        elif 'email' in operator_lower:
            return f"from airflow.operators.email import {operator_type}"
        elif 'docker' in operator_lower:
            return f"from airflow.providers.docker.operators.docker import {operator_type}"
        elif 'http' in operator_lower:
            return f"from airflow.providers.http.operators.http import {operator_type}"
        elif 'sql' in operator_lower:
            return f"from airflow.operators.sql import {operator_type}"
        else:
            # Default guess
            return f"from airflow.operators import {operator_type}"