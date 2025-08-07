from typing import List, Dict, Any
from .base_agent import BaseAgent, AgentResponse
from .dependency_graph_agent import DependencyGraph

class CodeAssemblyAgent(BaseAgent):
    def __init__(self, config):
        super().__init__(config)
    
    def process(self, components: Dict[str, Any]) -> AgentResponse:
        try:
            dag_structure = components['dag_structure']
            operator_code = components['operator_code']
            dependency_graph = components['dependency_graph']
            
            # Get expected operators for completeness validation
            expected_operators = []
            if 'expected_tasks' in components:
                expected_operators.extend(components['expected_tasks'])
            if 'expected_sensors' in components:
                expected_operators.extend(components['expected_sensors'])
            
            # Assemble the complete DAG file
            dag_code = self._assemble_dag_code(
                dag_structure, operator_code, dependency_graph
            )
            
            # Validate completeness if we have expected operators
            if expected_operators:
                self._validate_completeness(dag_code, expected_operators)
            
            # Format and validate the code
            formatted_code = self._format_code(dag_code)
            
            return AgentResponse(success=True, data=formatted_code)
            
        except Exception as e:
            return AgentResponse(success=False, error=f"Error assembling code: {str(e)}")
    
    def _assemble_dag_code(self, structure: Dict[str, Any], 
                          operators: List[str], 
                          graph: DependencyGraph) -> str:
        
        sections = []
        
        # Add imports
        sections.append("# Generated Airflow DAG")
        sections.append("")
        sections.extend(structure['imports'])
        sections.append("")
        
        # Add default args
        sections.append("# Default arguments")
        sections.append(structure['default_args'])
        sections.append("")
        
        # Add DAG definition
        sections.append("# DAG definition")
        sections.append(structure['dag_definition'])
        sections.append("")
        
        # Add operator definitions - validate each one
        sections.append("# Task and sensor definitions")
        for op_code in operators:
            # Validate and clean operator code
            clean_code = self._validate_and_clean_operator_code(op_code)
            if clean_code:
                sections.append(clean_code.strip())
                sections.append("")
        
        # Add dependencies with validation
        if graph.airflow_dependencies:
            sections.append("# Task dependencies")
            valid_dependencies = self._validate_and_fix_dependencies(graph.airflow_dependencies, sections)
            for dep in valid_dependencies:
                sections.append(dep)
            sections.append("")
        
        return "\n".join(sections)
    
    def _format_code(self, code: str) -> str:
        lines = code.split('\n')
        formatted_lines = []
        
        for line in lines:
            # Clean up extra whitespace
            if line.strip():
                formatted_lines.append(line.rstrip())
            else:
                formatted_lines.append('')
        
        # Remove excessive blank lines
        result = []
        blank_count = 0
        
        for line in formatted_lines:
            if not line.strip():
                blank_count += 1
                if blank_count <= 2:  # Allow max 2 consecutive blank lines
                    result.append(line)
            else:
                blank_count = 0
                result.append(line)
        
        # Ensure file ends with single newline
        while result and not result[-1].strip():
            result.pop()
        result.append('')
        
        return '\n'.join(result)
    
    def _validate_and_clean_operator_code(self, op_code: str) -> str:
        """Validate and clean operator code before including in DAG"""
        if not op_code or not op_code.strip():
            print(f"🔍 DEBUG: Empty operator code, skipping")
            return ""
            
        code = op_code.strip()
        print(f"🔍 DEBUG: Validating operator code: {code[:100]}...")
        
        # Check for JSON contamination
        if self._contains_json(code):
            print(f"⚠️  Filtering out JSON content from operator code")
            code = self._remove_json_content(code)
            
        if not code:
            print(f"🔍 DEBUG: Code empty after JSON removal")
            return ""
        
        # Use operator-specific validation instead of general Python compilation
        if not self._is_valid_operator_code(code):
            print(f"⚠️  Invalid operator code detected, skipping: {code[:100]}...")
            print(f"🔍 DEBUG: Full rejected code: {repr(code[:300])}")
            return ""
            
        print(f"✅ DEBUG: Operator code validated successfully")
        return code
    
    def _contains_json(self, code: str) -> bool:
        """Check if code contains JSON content"""
        lines = code.strip().split('\n')
        for line in lines:
            line_stripped = line.strip()
            if (line_stripped.startswith('json') or 
                (line_stripped.startswith('{') and line_stripped.endswith('}') and len(line_stripped) > 10)):
                return True
        return False
    
    def _remove_json_content(self, code: str) -> str:
        """Remove JSON blocks from code"""
        lines = code.strip().split('\n')
        cleaned_lines = []
        skip_json = False
        brace_count = 0
        
        for line in lines:
            line_stripped = line.strip()
            
            # Start skipping if we see JSON markers
            if line_stripped.startswith('json') or (line_stripped.startswith('{') and not '=' in line):
                skip_json = True
                brace_count = 0
                
            if skip_json:
                # Count braces to know when JSON block ends
                brace_count += line_stripped.count('{') - line_stripped.count('}')
                if brace_count <= 0 and ('}' in line_stripped):
                    skip_json = False
                continue
                
            # Keep lines that look like Python
            if line_stripped and self._is_python_line(line_stripped):
                cleaned_lines.append(line)
        
        return '\n'.join(cleaned_lines)
    
    def _is_python_line(self, line: str) -> bool:
        """Check if a line looks like Python code"""
        line = line.strip()
        
        # Skip empty lines (they're fine)
        if not line:
            return True
            
        # Skip obvious JSON
        if line.startswith(('"', 'json')) and not line.startswith('"'):  # Allow string literals
            return False
            
        # Python patterns
        python_indicators = ['=', 'import', 'from', 'def', 'class', 'if', 'for', 'while', 'try', '#', 'return']
        return any(indicator in line for indicator in python_indicators) or line.endswith((',', ')', ':'))
    
    def _is_valid_operator_code(self, code: str) -> bool:
        """Check if code looks like valid Airflow operator definition"""
        # For operator code, we use pattern matching instead of compilation
        # because operators depend on imports/variables that exist in DAG context
        
        code = code.strip()
        lines = code.split('\n')
        
        # Look for operator assignment pattern: task_id = OperatorType(...)
        operator_pattern_found = False
        
        for line in lines:
            line = line.strip()
            if not line or line.startswith('#'):
                continue
                
            # Check for operator assignment pattern
            if '=' in line and 'Operator(' in line:
                # Basic operator pattern: something = SomeOperator(
                operator_pattern_found = True
                break
                
            # Also accept sensor patterns  
            if '=' in line and 'Sensor(' in line:
                operator_pattern_found = True
                break
        
        if not operator_pattern_found:
            print(f"🔍 DEBUG: No operator pattern found in code")
            return False
        
        # Check for obvious syntax errors using basic parsing
        try:
            # Try to parse as AST without executing
            import ast
            ast.parse(code)
            return True
        except SyntaxError as e:
            print(f"🔍 DEBUG: Syntax error in operator code: {e}")
            return False
        except Exception:
            # If AST parsing fails for other reasons, be permissive
            # and assume it's valid if it has the right patterns
            return operator_pattern_found

    def _is_valid_python_code(self, code: str) -> bool:
        """Check if code is valid Python syntax using compilation"""
        try:
            compile(code, '<string>', 'exec')
            return True
        except SyntaxError:
            return False

    def _validate_completeness(self, dag_code: str, expected_operators: List[str]) -> None:
        """Validate that all expected operators are present in the final DAG"""
        print(f"🔍 DEBUG: Checking completeness for expected operators: {expected_operators}")
        
        missing_operators = []
        defined_operators = []
        
        # Find all operator definitions in the DAG code
        for line in dag_code.split('\n'):
            line = line.strip()
            if '=' in line and ('Operator(' in line or 'Sensor(' in line):
                # Extract operator name (left side of assignment)
                operator_name = line.split('=')[0].strip()
                defined_operators.append(operator_name)
        
        print(f"🔍 DEBUG: Found defined operators: {defined_operators}")
        
        # Check which expected operators are missing
        for expected_op in expected_operators:
            if expected_op not in defined_operators:
                missing_operators.append(expected_op)
        
        if missing_operators:
            print(f"\n❌ CRITICAL WARNING: DAG is incomplete!")
            print(f"❌ Missing operator definitions: {', '.join(missing_operators)}")
            print(f"⚠️  This DAG will fail if executed in Airflow")
            print(f"💡 Expected {len(expected_operators)} operators, but only {len(defined_operators)} are defined")
            print(f"✅ Successfully defined: {', '.join(defined_operators) if defined_operators else 'None'}")
            print("")
        else:
            print(f"✅ Completeness check passed: All {len(expected_operators)} expected operators are defined")

    def _validate_and_fix_dependencies(self, dependencies: List[str], dag_sections: List[str]) -> List[str]:
        """Validate dependencies and fix references to undefined operators"""
        print(f"🔍 DEBUG: Validating {len(dependencies)} dependencies")
        
        # Extract all defined operator names from the DAG sections
        defined_operators = set()
        for section in dag_sections:
            for line in section.split('\n'):
                line = line.strip()
                if '=' in line and ('Operator(' in line or 'Sensor(' in line):
                    # Extract operator name (left side of assignment)
                    operator_name = line.split('=')[0].strip()
                    defined_operators.add(operator_name)
        
        print(f"🔍 DEBUG: Found defined operators: {sorted(defined_operators)}")
        
        valid_dependencies = []
        fixed_dependencies = []
        
        for dep_string in dependencies:
            print(f"🔍 DEBUG: Processing dependency: {dep_string}")
            
            # Extract all variable references from the dependency string
            referenced_ops = self._extract_operator_references(dep_string)
            undefined_ops = [op for op in referenced_ops if op not in defined_operators]
            
            if undefined_ops:
                print(f"⚠️  Dependency references undefined operators: {undefined_ops}")
                
                # Try to fix the dependency by removing undefined references
                fixed_dep = self._fix_dependency_string(dep_string, defined_operators, undefined_ops)
                
                if fixed_dep:
                    print(f"🔧 Fixed dependency: {dep_string} -> {fixed_dep}")
                    fixed_dependencies.append(dep_string)
                    valid_dependencies.append(fixed_dep)
                else:
                    print(f"❌ Skipping unfixable dependency: {dep_string}")
                    fixed_dependencies.append(dep_string)
            else:
                # Dependency is valid as-is
                valid_dependencies.append(dep_string)
        
        if fixed_dependencies:
            print(f"\n⚠️  DEPENDENCY WARNING: Fixed {len(fixed_dependencies)} dependencies that referenced undefined operators")
            print("💡 This is normal if some operators failed to generate properly")
        
        return valid_dependencies
    
    def _extract_operator_references(self, dep_string: str) -> List[str]:
        """Extract operator variable names from dependency string"""
        import re
        
        # Remove brackets and split on >> to get all parts
        parts = dep_string.replace('[', '').replace(']', '').split('>>')
        
        references = []
        for part in parts:
            part = part.strip()
            if ',' in part:
                # Multiple operators in a list
                ops = [op.strip() for op in part.split(',')]
                references.extend(ops)
            elif part:
                # Single operator
                references.append(part)
        
        return references
    
    def _fix_dependency_string(self, dep_string: str, defined_ops: set, undefined_ops: List[str]) -> str:
        """Try to fix a dependency string by removing undefined operator references"""
        # For now, if any operator is undefined, skip the entire dependency
        # In the future, we could be smarter about partial fixes
        
        defined_refs = []
        all_refs = self._extract_operator_references(dep_string)
        
        for ref in all_refs:
            if ref in defined_ops:
                defined_refs.append(ref)
        
        # If we have at least 2 defined operators, we can create a simple dependency
        if len(defined_refs) >= 2:
            # Create simple chain: first >> second >> ... >> last
            return ' >> '.join(defined_refs)
        elif len(defined_refs) == 1:
            # Single operator - can't create a dependency
            print(f"🔍 DEBUG: Only one defined operator ({defined_refs[0]}) in dependency, skipping")
            return ""
        else:
            # No defined operators
            print(f"🔍 DEBUG: No defined operators in dependency, skipping")
            return ""

    def validate_syntax(self, code: str) -> bool:
        """Basic syntax validation - kept for backward compatibility"""
        return self._is_valid_python_code(code)