from typing import List, Dict, Set, Tuple
from pydantic import BaseModel
from .base_agent import BaseAgent, AgentResponse
from .requirements_parser_agent import ParsedRequirements, DependencyRequirement
from .web_resource_agent import WebResourceAgent

class DependencyGraph(BaseModel):
    nodes: Set[str]
    edges: List[Tuple[str, str]]
    airflow_dependencies: List[str]

class DependencyGraphBuilderAgent(BaseAgent):
    def __init__(self, config):
        super().__init__(config)
        self.web_agent = WebResourceAgent(config)
    
    def process(self, requirements: ParsedRequirements) -> AgentResponse:
        try:
            # Collect all node IDs
            nodes = set()
            
            # Add task nodes
            for task in requirements.tasks:
                nodes.add(task.task_id)
            
            # Add sensor nodes
            for sensor in requirements.sensors:
                nodes.add(sensor.sensor_id)
            
            # Build edges from dependencies
            edges = []
            airflow_deps = []
            
            # Process dependencies with intelligence
            airflow_deps = self._process_dependencies_intelligently(requirements.dependencies, nodes)
            
            # Build edges from processed dependencies
            edges = []
            for dep_string in airflow_deps:
                parsed_edges = self._parse_dependency_string_to_edges(dep_string)
                edges.extend(parsed_edges)
            
            # Validate no cycles exist
            if self._has_cycle(nodes, edges):
                return AgentResponse(
                    success=False, 
                    error="Circular dependency detected in the DAG structure"
                )
            
            graph = DependencyGraph(
                nodes=nodes,
                edges=edges,
                airflow_dependencies=airflow_deps
            )
            
            return AgentResponse(success=True, data=graph)
            
        except Exception as e:
            return AgentResponse(success=False, error=f"Error building dependency graph: {str(e)}")
    
    def _has_cycle(self, nodes: Set[str], edges: List[Tuple[str, str]]) -> bool:
        # Build adjacency list
        graph = {node: [] for node in nodes}
        for source, target in edges:
            if source in graph:
                graph[source].append(target)
        
        # DFS cycle detection
        visited = set()
        rec_stack = set()
        
        def dfs(node):
            if node in rec_stack:
                return True
            if node in visited:
                return False
            
            visited.add(node)
            rec_stack.add(node)
            
            for neighbor in graph.get(node, []):
                if dfs(neighbor):
                    return True
            
            rec_stack.remove(node)
            return False
        
        for node in nodes:
            if node not in visited:
                if dfs(node):
                    return True
        
        return False
    
    def _process_dependencies_intelligently(self, dependencies: List[DependencyRequirement], nodes: Set[str]) -> List[str]:
        """Process dependencies using intelligent patterns and web-based learning"""
        airflow_deps = []
        
        # Generate basic dependencies
        for dep in dependencies:
            basic_deps = self._generate_basic_dependency_patterns(dep)
            airflow_deps.extend(basic_deps)
        
        # Apply intelligent optimizations
        optimized_deps = self._optimize_dependencies_with_patterns(airflow_deps, nodes)
        
        # Add error handling and retry patterns if appropriate
        enhanced_deps = self._add_error_handling_patterns(optimized_deps, nodes)
        
        return enhanced_deps
    
    def _generate_basic_dependency_patterns(self, dep: DependencyRequirement) -> List[str]:
        """Generate basic dependency patterns with improved syntax"""
        patterns = []
        
        if len(dep.upstream) == 1 and len(dep.downstream) == 1:
            # Simple one-to-one dependency
            patterns.append(f"{dep.upstream[0]} >> {dep.downstream[0]}")
        
        elif len(dep.upstream) > 1 and len(dep.downstream) == 1:
            # Fan-in pattern - multiple upstream tasks to one downstream
            upstream_list = "[" + ", ".join(dep.upstream) + "]"
            patterns.append(f"{upstream_list} >> {dep.downstream[0]}")
        
        elif len(dep.upstream) == 1 and len(dep.downstream) > 1:
            # Fan-out pattern - one upstream to multiple downstream
            downstream_list = "[" + ", ".join(dep.downstream) + "]"
            patterns.append(f"{dep.upstream[0]} >> {downstream_list}")
        
        else:
            # Complex many-to-many - use cross product or intelligent grouping
            patterns.extend(self._handle_complex_dependencies(dep))
        
        return patterns
    
    def _handle_complex_dependencies(self, dep: DependencyRequirement) -> List[str]:
        """Handle complex many-to-many dependencies intelligently"""
        patterns = []
        
        # Strategy 1: Full cross-product for simple cases
        if len(dep.upstream) * len(dep.downstream) <= 6:
            for upstream in dep.upstream:
                for downstream in dep.downstream:
                    patterns.append(f"{upstream} >> {downstream}")
        
        # Strategy 2: Use intermediate task for complex cases
        else:
            # Create logical groups or use list syntax
            upstream_list = "[" + ", ".join(dep.upstream) + "]"
            downstream_list = "[" + ", ".join(dep.downstream) + "]"
            patterns.append(f"{upstream_list} >> {downstream_list}")
        
        return patterns
    
    def _optimize_dependencies_with_patterns(self, dependencies: List[str], nodes: Set[str]) -> List[str]:
        """Optimize dependencies using real-world patterns"""
        try:
            # Use web agent to find optimization patterns
            optimization_prompt = f"""
            Analyze these Airflow dependency patterns and suggest optimizations based on real-world best practices:
            
            Dependencies: {dependencies}
            Tasks: {list(nodes)}
            
            Consider:
            1. Parallel execution opportunities
            2. Common dependency anti-patterns
            3. Performance optimizations
            4. Error isolation patterns
            
            Return optimized dependency list maintaining the same logical flow.
            """
            
            response = self.web_agent.generate(optimization_prompt)
            
            # Try to extract optimized dependencies from response
            optimized = self._extract_dependencies_from_response(response.text)
            
            if optimized:
                return optimized
        
        except Exception as e:
            print(f"Dependency optimization failed: {e}")
        
        return dependencies
    
    def _add_error_handling_patterns(self, dependencies: List[str], nodes: Set[str]) -> List[str]:
        """Add error handling and monitoring patterns"""
        enhanced = dependencies.copy()
        
        # Look for sensor tasks that should trigger before main processing
        sensors = [node for node in nodes if 'sensor' in node.lower()]
        main_tasks = [node for node in nodes if 'sensor' not in node.lower()]
        
        # Add sensor-to-task dependencies if not already present
        for sensor in sensors:
            for task in main_tasks:
                sensor_dep = f"{sensor} >> {task}"
                if not any(sensor_dep in dep or f"[{sensor}" in dep for dep in enhanced):
                    # Check if this makes logical sense
                    if self._should_add_sensor_dependency(sensor, task):
                        enhanced.append(sensor_dep)
        
        return enhanced
    
    def _should_add_sensor_dependency(self, sensor: str, task: str) -> bool:
        """Determine if sensor should depend on task based on naming patterns"""
        sensor_lower = sensor.lower()
        task_lower = task.lower()
        
        # Common patterns where sensors should precede tasks
        sensor_patterns = ['file', 'external', 's3', 'database', 'api']
        
        for pattern in sensor_patterns:
            if pattern in sensor_lower:
                return True
        
        # If sensor and task have similar names, likely related
        if any(word in task_lower for word in sensor_lower.split('_')):
            return True
        
        return False
    
    def _extract_dependencies_from_response(self, response_text: str) -> List[str]:
        """Extract dependency patterns from AI response"""
        dependencies = []
        lines = response_text.split('\n')
        
        for line in lines:
            line = line.strip()
            if '>>' in line and not line.startswith('#'):
                # Clean up the line
                if line.startswith('-'):
                    line = line[1:].strip()
                
                dependencies.append(line)
        
        return dependencies
    
    def _parse_dependency_string_to_edges(self, dep_string: str) -> List[Tuple[str, str]]:
        """Parse a dependency string back into edges for cycle detection"""
        edges = []
        
        if '>>' not in dep_string:
            return edges
        
        parts = dep_string.split('>>')
        if len(parts) != 2:
            return edges
        
        upstream_part = parts[0].strip()
        downstream_part = parts[1].strip()
        
        # Parse upstream (can be single task or list)
        upstream_tasks = self._parse_task_list(upstream_part)
        downstream_tasks = self._parse_task_list(downstream_part)
        
        # Create edges
        for upstream in upstream_tasks:
            for downstream in downstream_tasks:
                edges.append((upstream, downstream))
        
        return edges
    
    def _parse_task_list(self, task_part: str) -> List[str]:
        """Parse task part which can be single task or [task1, task2, ...]"""
        task_part = task_part.strip()
        
        if task_part.startswith('[') and task_part.endswith(']'):
            # List of tasks
            task_list = task_part[1:-1].strip()
            tasks = [task.strip() for task in task_list.split(',')]
            return [task for task in tasks if task]
        else:
            # Single task
            return [task_part] if task_part else []