import os
from typing import Optional
from dotenv import load_dotenv

class Config:
    def __init__(self):
        # Always load environment variables first
        load_dotenv()
        
        self.google_api_key: Optional[str] = os.getenv('GOOGLE_API_KEY')
        self.model_name: str = 'gemini-1.5-pro'
        self.temperature: float = 0.1
        self.max_output_tokens: int = 8192
    
    def validate(self) -> bool:
        if not self.google_api_key:
            raise ValueError(
                "GOOGLE_API_KEY environment variable is required. "
                "Please set it with: export GOOGLE_API_KEY='your-api-key'"
            )
        return True
    
    @staticmethod
    def ensure_api_key():
        """Quick check for API key availability"""
        load_dotenv()
        return os.getenv('GOOGLE_API_KEY') is not None