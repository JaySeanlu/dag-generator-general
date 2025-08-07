import json
import os
import time
from typing import Dict, List, Any, Optional
from .base_agent import BaseAgent, AgentResponse

class WebResourceAgent(BaseAgent):
    def __init__(self, config):
        super().__init__(config)
        self.cache_dir = "cache"
        self.cache_duration = 3600  # 1 hour cache
        self.ensure_cache_dir()
    
    def ensure_cache_dir(self):
        """Create cache directory if it doesn't exist"""
        if not os.path.exists(self.cache_dir):
            os.makedirs(self.cache_dir)
    
    def process(self, request: Dict[str, Any]) -> AgentResponse:
        """Main process method for handling different types of web resource requests"""
        try:
            request_type = request.get('type')
            
            if request_type == 'fetch_operators':
                return self._fetch_airflow_operators()
            elif request_type == 'fetch_dag_examples':
                return self._fetch_dag_examples(request.get('operator_type'))
            elif request_type == 'fetch_operator_template':
                return self._fetch_operator_template(request.get('operator_name'))
            elif request_type == 'search_github_examples':
                return self._search_github_examples(request.get('query'))
            else:
                return AgentResponse(success=False, error=f"Unknown request type: {request_type}")
                
        except Exception as e:
            return AgentResponse(success=False, error=f"Error processing web resource request: {str(e)}")
    
    def _get_cached_data(self, cache_key: str) -> Optional[Dict]:
        """Get cached data if it exists and is still valid"""
        cache_file = os.path.join(self.cache_dir, f"{cache_key}.json")
        
        if os.path.exists(cache_file):
            try:
                with open(cache_file, 'r') as f:
                    cached = json.load(f)
                
                # Check if cache is still valid
                if time.time() - cached.get('timestamp', 0) < self.cache_duration:
                    return cached.get('data')
            except:
                pass
        
        return None
    
    def _cache_data(self, cache_key: str, data: Any):
        """Cache data with timestamp"""
        cache_file = os.path.join(self.cache_dir, f"{cache_key}.json")
        
        cache_entry = {
            'timestamp': time.time(),
            'data': data
        }
        
        try:
            with open(cache_file, 'w') as f:
                json.dump(cache_entry, f, indent=2)
        except Exception as e:
            print(f"Warning: Failed to cache data: {e}")
    
    def _fetch_airflow_operators(self) -> AgentResponse:
        """Fetch comprehensive list of Airflow operators from documentation"""
        cache_key = "airflow_operators"
        cached_data = self._get_cached_data(cache_key)
        
        if cached_data:
            return AgentResponse(success=True, data=cached_data)
        
        try:
            # Use AI to research and compile operator information
            prompt = """
            Research and compile a comprehensive list of Apache Airflow operators available in 2024.
            Include:
            1. Core operators (built into airflow.operators)
            2. Provider operators (from airflow.providers)
            3. Popular community operators
            
            For each operator, provide:
            - Name
            - Import path
            - Key parameters
            - Brief description
            - Common use cases
            
            Return as JSON structure:
            {
                "core_operators": [...],
                "provider_operators": {...},
                "last_updated": "timestamp"
            }
            """
            
            response = self.generate(prompt)
            
            # Parse and validate the response
            operators_data = self._parse_operators_response(response.text)
            
            # Cache the result
            self._cache_data(cache_key, operators_data)
            
            return AgentResponse(success=True, data=operators_data)
            
        except Exception as e:
            return AgentResponse(success=False, error=f"Failed to fetch operators: {str(e)}")
    
    def _fetch_dag_examples(self, operator_type: str) -> AgentResponse:
        """Fetch real DAG examples for specific operator types"""
        cache_key = f"dag_examples_{operator_type}"
        cached_data = self._get_cached_data(cache_key)
        
        if cached_data:
            return AgentResponse(success=True, data=cached_data)
        
        try:
            prompt = f"""
            Find real-world Apache Airflow examples that use {operator_type} and return actual Python code.
            
            IMPORTANT: Return ONLY executable Python code examples, NOT JSON or metadata.
            
            For each example, provide the actual Python operator instantiation code like:
            
            task_name = {operator_type}(
                task_id='task_name',
                # actual parameters here
                dag=dag
            )
            
            Focus on realistic, working parameter values that would be used in production.
            Return multiple code examples separated by blank lines, not JSON structure.
            """
            
            response = self.generate(prompt)
            examples_data = self._parse_examples_response(response.text)
            
            self._cache_data(cache_key, examples_data)
            return AgentResponse(success=True, data=examples_data)
            
        except Exception as e:
            return AgentResponse(success=False, error=f"Failed to fetch DAG examples: {str(e)}")
    
    def _fetch_operator_template(self, operator_name: str) -> AgentResponse:
        """Fetch template and usage patterns for specific operator"""
        cache_key = f"operator_template_{operator_name}"
        cached_data = self._get_cached_data(cache_key)
        
        if cached_data:
            return AgentResponse(success=True, data=cached_data)
        
        try:
            prompt = f"""
            Generate a comprehensive template and usage guide for the {operator_name} Airflow operator.
            
            Include:
            1. Import statement
            2. Basic template with all key parameters
            3. Common parameter values and examples
            4. Best practices for this operator
            5. Common patterns and use cases
            6. Error handling recommendations
            
            Return as structured data with template code and documentation.
            """
            
            response = self.generate(prompt)
            template_data = self._parse_template_response(response.text)
            
            self._cache_data(cache_key, template_data)
            return AgentResponse(success=True, data=template_data)
            
        except Exception as e:
            return AgentResponse(success=False, error=f"Failed to fetch operator template: {str(e)}")
    
    def _search_github_examples(self, query: str) -> AgentResponse:
        """Search GitHub for relevant Airflow DAG examples"""
        cache_key = f"github_search_{hash(query)}"
        cached_data = self._get_cached_data(cache_key)
        
        if cached_data:
            return AgentResponse(success=True, data=cached_data)
        
        try:
            prompt = f"""
            Search for Apache Airflow examples on GitHub related to: {query}
            
            Focus on these repositories:
            - apache/airflow
            - astronomer/ded-ultimate-guide-to-dags
            - aws-samples/amazon-mwaa-examples
            - Other popular Airflow example repositories
            
            Extract:
            1. Relevant code patterns
            2. Best practices
            3. Working examples
            4. Common configurations
            
            Return structured data with code examples and repository sources.
            """
            
            response = self.generate(prompt)
            search_results = self._parse_search_response(response.text)
            
            self._cache_data(cache_key, search_results)
            return AgentResponse(success=True, data=search_results)
            
        except Exception as e:
            return AgentResponse(success=False, error=f"Failed to search GitHub: {str(e)}")
    
    def _parse_operators_response(self, response_text: str) -> Dict:
        """Parse and validate operators response"""
        try:
            # Clean up the response if it has markdown formatting
            clean_text = response_text.strip()
            if clean_text.startswith('```json'):
                clean_text = clean_text[7:]
            if clean_text.endswith('```'):
                clean_text = clean_text[:-3]
            
            data = json.loads(clean_text)
            return data
        except json.JSONDecodeError:
            # Fallback to a basic structure if parsing fails
            return {
                "core_operators": [],
                "provider_operators": {},
                "error": "Failed to parse operators response"
            }
    
    def _parse_examples_response(self, response_text: str) -> Dict:
        """Parse DAG examples response - now expecting Python code, not JSON"""
        try:
            clean_text = response_text.strip()
            
            # Remove markdown code blocks if present
            if clean_text.startswith('```python'):
                clean_text = clean_text[9:]
            elif clean_text.startswith('```'):
                clean_text = clean_text[3:]
                
            if clean_text.endswith('```'):
                clean_text = clean_text[:-3]
            
            clean_text = clean_text.strip()
            
            # Split multiple examples by double newlines
            example_blocks = [block.strip() for block in clean_text.split('\n\n') if block.strip()]
            
            # Return as structured data compatible with existing code
            return {
                "examples": [{"code": block} for block in example_blocks if self._is_python_code(block)],
                "raw_response": clean_text
            }
            
        except Exception as e:
            return {
                "examples": [],
                "error": f"Failed to parse examples response: {str(e)}",
                "raw_response": response_text
            }
    
    def _parse_template_response(self, response_text: str) -> Dict:
        """Parse operator template response"""
        try:
            clean_text = response_text.strip()
            if clean_text.startswith('```json'):
                clean_text = clean_text[7:]
            if clean_text.endswith('```'):
                clean_text = clean_text[:-3]
            
            return json.loads(clean_text)
        except json.JSONDecodeError:
            return {
                "template": "",
                "import_path": "",
                "parameters": {},
                "error": "Failed to parse template response"
            }
    
    def _parse_search_response(self, response_text: str) -> Dict:
        """Parse GitHub search response"""
        try:
            clean_text = response_text.strip()
            if clean_text.startswith('```json'):
                clean_text = clean_text[7:]
            if clean_text.endswith('```'):
                clean_text = clean_text[:-3]
            
            return json.loads(clean_text)
        except json.JSONDecodeError:
            return {
                "results": [],
                "error": "Failed to parse search response"
            }
    
    def _is_python_code(self, text: str) -> bool:
        """Check if text looks like Python code"""
        text = text.strip()
        
        # Basic heuristics for Python code
        python_indicators = [
            '=',  # Assignment
            '(',  # Function calls
            'import',  # Import statements
            'def ',  # Function definitions
            'class ',  # Class definitions
        ]
        
        # Should not be JSON
        if text.startswith('{') and text.endswith('}'):
            return False
        if text.startswith('json'):
            return False
            
        # Should have some Python-like syntax
        return any(indicator in text for indicator in python_indicators)

    def get_operator_info(self, operator_name: str) -> Dict:
        """Convenience method to get operator information"""
        result = self._fetch_operator_template(operator_name)
        if result.success:
            return result.data
        return {}

    def clear_cache(self):
        """Clear all cached data"""
        try:
            for filename in os.listdir(self.cache_dir):
                if filename.endswith('.json'):
                    os.remove(os.path.join(self.cache_dir, filename))
            return True
        except Exception as e:
            print(f"Error clearing cache: {e}")
            return False