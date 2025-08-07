import json
import os
import time
from typing import Dict, List, Any, Optional
from .web_resource_agent import WebResourceAgent
from .base_agent import AgentResponse

class OperatorRegistry:
    """
    Central registry for all Airflow operators with dynamic web-based lookup
    """
    
    def __init__(self, config):
        self.web_agent = WebResourceAgent(config)
        self._operators_cache = None
        self._registry_file = os.path.join("cache", "operator_registry.json")
        
        # Core operators that are always available
        self._core_operators = {
            "PythonOperator": {
                "import_path": "airflow.operators.python.PythonOperator",
                "category": "core",
                "description": "Executes a Python callable",
                "key_params": ["python_callable", "op_args", "op_kwargs"],
                "template": """
{task_id} = PythonOperator(
    task_id='{task_id}',
    python_callable={python_callable},
    dag=dag
)"""
            },
            "BashOperator": {
                "import_path": "airflow.operators.bash.BashOperator", 
                "category": "core",
                "description": "Executes a Bash command",
                "key_params": ["bash_command"],
                "template": """
{task_id} = BashOperator(
    task_id='{task_id}',
    bash_command='{bash_command}',
    dag=dag
)"""
            }
        }
    
    def get_operator_info(self, operator_name: str) -> Optional[Dict[str, Any]]:
        """Get comprehensive information about an operator"""
        
        # First check core operators
        if operator_name in self._core_operators:
            return self._core_operators[operator_name]
        
        # Check cached operators
        operators = self._load_operators_registry()
        if operator_name in operators.get("all_operators", {}):
            return operators["all_operators"][operator_name]
        
        # Fetch from web if not found
        web_result = self.web_agent._fetch_operator_template(operator_name)
        if web_result.success and web_result.data:
            operator_info = web_result.data
            # Add to registry for future use
            self._add_operator_to_registry(operator_name, operator_info)
            return operator_info
        
        return None
    
    def get_all_operators(self) -> Dict[str, Any]:
        """Get all available operators from registry and web sources"""
        operators = self._load_operators_registry()
        
        # If registry is empty or outdated, refresh from web
        if not operators.get("all_operators") or self._should_refresh_registry():
            self._refresh_operators_registry()
            operators = self._load_operators_registry()
        
        # Merge with core operators
        all_ops = {**self._core_operators}
        all_ops.update(operators.get("all_operators", {}))
        
        return all_ops
    
    def search_operators(self, query: str) -> List[Dict[str, Any]]:
        """Search for operators by name, description, or category"""
        all_operators = self.get_all_operators()
        results = []
        
        query_lower = query.lower()
        
        for name, info in all_operators.items():
            if (query_lower in name.lower() or 
                query_lower in info.get("description", "").lower() or
                query_lower in info.get("category", "").lower()):
                
                results.append({
                    "name": name,
                    "info": info
                })
        
        return results
    
    def get_operators_by_category(self, category: str) -> Dict[str, Any]:
        """Get all operators in a specific category"""
        all_operators = self.get_all_operators()
        filtered = {}
        
        for name, info in all_operators.items():
            if info.get("category", "").lower() == category.lower():
                filtered[name] = info
        
        return filtered
    
    def get_import_statement(self, operator_name: str) -> Optional[str]:
        """Get the import statement for an operator"""
        operator_info = self.get_operator_info(operator_name)
        if operator_info and "import_path" in operator_info:
            import_path = operator_info["import_path"]
            return f"from {'.'.join(import_path.split('.')[:-1])} import {operator_name}"
        return None
    
    def get_template(self, operator_name: str) -> Optional[str]:
        """Get the code template for an operator"""
        operator_info = self.get_operator_info(operator_name)
        if operator_info and "template" in operator_info:
            return operator_info["template"]
        return None
    
    def _load_operators_registry(self) -> Dict[str, Any]:
        """Load operators from local registry file"""
        if os.path.exists(self._registry_file):
            try:
                with open(self._registry_file, 'r') as f:
                    return json.load(f)
            except Exception as e:
                print(f"Warning: Failed to load operator registry: {e}")
        
        return {"all_operators": {}, "last_updated": 0}
    
    def _save_operators_registry(self, data: Dict[str, Any]):
        """Save operators registry to local file"""
        os.makedirs(os.path.dirname(self._registry_file), exist_ok=True)
        
        try:
            with open(self._registry_file, 'w') as f:
                json.dump(data, f, indent=2)
        except Exception as e:
            print(f"Warning: Failed to save operator registry: {e}")
    
    def _should_refresh_registry(self) -> bool:
        """Check if registry should be refreshed (older than 24 hours)"""
        registry = self._load_operators_registry()
        last_updated = registry.get("last_updated", 0)
        
        return (time.time() - last_updated) > 86400  # 24 hours
    
    def _refresh_operators_registry(self):
        """Refresh the operators registry from web sources"""
        print("🔄 Refreshing operator registry from web sources...")
        
        # Fetch all operators from web agent
        web_result = self.web_agent._fetch_airflow_operators()
        
        if web_result.success and web_result.data:
            registry_data = {
                "all_operators": self._process_web_operators(web_result.data),
                "last_updated": int(time.time()),
                "source": "web_refresh"
            }
            
            self._save_operators_registry(registry_data)
            print(f"✅ Registry refreshed with {len(registry_data['all_operators'])} operators")
        else:
            print(f"⚠️ Failed to refresh registry: {web_result.error}")
    
    def _process_web_operators(self, web_data: Dict) -> Dict[str, Any]:
        """Process operators data from web agent into registry format"""
        processed = {}
        
        # Process core operators
        for op in web_data.get("core_operators", []):
            if isinstance(op, dict) and "name" in op:
                processed[op["name"]] = {
                    "import_path": op.get("import_path", ""),
                    "category": "core",
                    "description": op.get("description", ""),
                    "key_params": op.get("key_params", []),
                    "template": op.get("template", ""),
                    "source": "web"
                }
        
        # Process provider operators
        provider_ops = web_data.get("provider_operators", {})
        for provider, ops in provider_ops.items():
            if isinstance(ops, list):
                for op in ops:
                    if isinstance(op, dict) and "name" in op:
                        processed[op["name"]] = {
                            "import_path": op.get("import_path", ""),
                            "category": provider,
                            "description": op.get("description", ""),
                            "key_params": op.get("key_params", []),
                            "template": op.get("template", ""),
                            "source": "web"
                        }
        
        return processed
    
    def _add_operator_to_registry(self, operator_name: str, operator_info: Dict[str, Any]):
        """Add a single operator to the registry"""
        registry = self._load_operators_registry()
        
        registry["all_operators"][operator_name] = operator_info
        registry["last_updated"] = int(time.time())
        
        self._save_operators_registry(registry)
    
    def get_operator_suggestions(self, description: str) -> List[Dict[str, Any]]:
        """Get operator suggestions based on description"""
        # Use web agent to find suitable operators
        search_result = self.web_agent._search_github_examples(f"airflow operator for {description}")
        
        suggestions = []
        if search_result.success and search_result.data:
            results = search_result.data.get("results", [])
            for result in results[:5]:  # Top 5 suggestions
                suggestions.append({
                    "operator": result.get("operator_name", ""),
                    "reason": result.get("reason", ""),
                    "example": result.get("example", "")
                })
        
        return suggestions
    
    def validate_operator(self, operator_name: str) -> bool:
        """Validate if an operator exists and is available"""
        return self.get_operator_info(operator_name) is not None
    
    def get_popular_operators(self, limit: int = 20) -> List[Dict[str, Any]]:
        """Get most commonly used operators"""
        # This could be enhanced with usage statistics
        popular_names = [
            "PythonOperator", "BashOperator", "EmailOperator", 
            "HttpOperator", "SQLExecuteQueryOperator", "DockerOperator",
            "ExternalTaskSensor", "FileSensor", "S3KeySensor",
            "SlackAPIPostOperator", "DummyOperator", "BranchPythonOperator"
        ]
        
        popular = []
        for name in popular_names[:limit]:
            info = self.get_operator_info(name)
            if info:
                popular.append({"name": name, "info": info})
        
        return popular