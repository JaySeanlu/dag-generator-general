from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional
import google.generativeai as genai
from config import Config

class BaseAgent:
    """Base agent that uses Google GenerativeAI with ADK-inspired architecture"""
    
    def __init__(self, config: Config):
        # Store config
        self.config = config
        
        # Initialize Google Generative AI directly (more reliable than ADK context issues)
        genai.configure(api_key=config.google_api_key)
        self.model = genai.GenerativeModel(
            config.model_name,
            system_instruction=self._get_agent_instruction()
        )
    
    def _get_agent_instruction(self) -> str:
        """Get specialized instruction for this agent"""
        return """You are a specialized agent for Airflow DAG generation.

CRITICAL RULES:
1. When asked for Python code, return ONLY executable Python code
2. When asked for JSON, return ONLY valid JSON without markdown formatting
3. NEVER mix JSON and Python code in the same response
4. NEVER include explanatory text unless explicitly requested
5. NEVER use markdown code blocks unless specifically asked

For code generation tasks:
- Return clean, executable Python code
- Use proper Airflow syntax and imports
- Focus on realistic, production-ready parameters
- Do not include JSON metadata or examples

Be precise and follow the requested format exactly."""
    
    def generate(self, prompt: str):
        """Generate content using Google Generative AI with ADK-style configuration"""
        try:
            generation_config = {
                "temperature": self.config.temperature,
                "max_output_tokens": self.config.max_output_tokens,
            }
            
            response = self.model.generate_content(
                prompt,
                generation_config=generation_config
            )
            
            # Create a simple response object that has .text attribute
            class SimpleResponse:
                def __init__(self, text):
                    self.text = text
            
            return SimpleResponse(response.text)
            
        except Exception as e:
            print(f"Generation failed: {e}")
            # Create a simple fallback that still follows the expected format  
            class SimpleResponse:
                def __init__(self, text):
                    self.text = text
            return SimpleResponse('{"error": "Generation failed", "message": "' + str(e).replace('"', '\\"') + '"}')
    
    @abstractmethod
    def process(self, input_data: Any) -> Any:
        pass

class AgentResponse:
    def __init__(self, success: bool, data: Any = None, error: Optional[str] = None):
        self.success = success
        self.data = data
        self.error = error