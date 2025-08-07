import os
from typing import Optional
from config import Config
from agents import (
    AgentResponse,
    RequirementsParserAgent,
    DependencyGraphBuilderAgent,
    TemplateGeneratorAgent,
    DAGStructureAgent,
    CodeAssemblyAgent
)

class DAGOrchestrator:
    def __init__(self, config: Optional[Config] = None):
        if config is None:
            config = Config()
        config.validate()
        
        # Initialize all specialized agents
        self.requirements_parser = RequirementsParserAgent(config)
        self.dependency_builder = DependencyGraphBuilderAgent(config)
        self.template_generator = TemplateGeneratorAgent(config)
        self.dag_structure_agent = DAGStructureAgent(config)
        self.code_assembler = CodeAssemblyAgent(config)
    
    def generate_dag(self, user_input: str, output_file: Optional[str] = None) -> AgentResponse:
        """
        Main orchestration method that coordinates all agents to generate a DAG
        """
        try:
            # Step 1: Parse requirements
            print("📋 Parsing requirements...")
            parse_result = self.requirements_parser.process(user_input)
            if not parse_result.success:
                return AgentResponse(success=False, error=f"Requirements parsing failed: {parse_result.error}")
            
            requirements = parse_result.data
            print(f"✅ Found {len(requirements.tasks)} tasks and {len(requirements.sensors)} sensors")
            
            # Step 2: Build dependency graph
            print("🔗 Building dependency graph...")
            graph_result = self.dependency_builder.process(requirements)
            if not graph_result.success:
                return AgentResponse(success=False, error=f"Dependency graph building failed: {graph_result.error}")
            
            dependency_graph = graph_result.data
            print(f"✅ Created graph with {len(dependency_graph.edges)} dependencies")
            
            # Step 3: Generate operator templates
            print("🏗️  Generating operator code...")
            template_data = {
                'tasks': requirements.tasks,
                'sensors': requirements.sensors
            }
            template_result = self.template_generator.process(template_data)
            if not template_result.success:
                return AgentResponse(success=False, error=f"Template generation failed: {template_result.error}")
            
            operator_code = template_result.data
            print(f"✅ Generated {len(operator_code)} operator definitions")
            
            # Step 4: Generate DAG structure
            print("🏛️  Creating DAG structure...")
            structure_result = self.dag_structure_agent.process(requirements)
            if not structure_result.success:
                return AgentResponse(success=False, error=f"DAG structure generation failed: {structure_result.error}")
            
            dag_structure = structure_result.data
            print("✅ DAG structure created")
            
            # Step 5: Assemble final code
            print("🔧 Assembling final DAG code...")
            assembly_data = {
                'dag_structure': dag_structure,
                'operator_code': operator_code,
                'dependency_graph': dependency_graph,
                'expected_tasks': [task.task_id for task in requirements.tasks],
                'expected_sensors': [sensor.sensor_id for sensor in requirements.sensors]
            }
            assembly_result = self.code_assembler.process(assembly_data)
            if not assembly_result.success:
                return AgentResponse(success=False, error=f"Code assembly failed: {assembly_result.error}")
            
            final_code = assembly_result.data
            print("✅ DAG code assembled")
            
            # Step 6: Write to file if requested
            if output_file:
                self._write_dag_file(final_code, output_file)
                print(f"📄 DAG written to {output_file}")
            
            return AgentResponse(
                success=True, 
                data={
                    'dag_code': final_code,
                    'dag_id': dag_structure['dag_id'],
                    'output_file': output_file
                }
            )
            
        except Exception as e:
            return AgentResponse(success=False, error=f"Orchestration failed: {str(e)}")
    
    def _write_dag_file(self, code: str, filename: str):
        """Write the generated DAG code to a file"""
        os.makedirs(os.path.dirname(filename) if os.path.dirname(filename) else '.', exist_ok=True)
        with open(filename, 'w') as f:
            f.write(code)
    
    def preview_dag(self, user_input: str) -> AgentResponse:
        """Generate and return DAG code without writing to file"""
        return self.generate_dag(user_input, output_file=None)