#!/usr/bin/env python3

import os
import sys
import argparse
from config import Config
from dag_orchestrator import DAGOrchestrator
from dotenv import load_dotenv

def main_with_args(user_input, output_file=None):
    """Main DAG generation function that accepts custom input"""
    load_dotenv() 
    
    # Set up configuration (ensure GOOGLE_API_KEY is set)
    if not os.getenv('GOOGLE_API_KEY'):
        print("⚠️  Please set GOOGLE_API_KEY environment variable")
        print("   export GOOGLE_API_KEY='your-google-api-key'")
        return False
    
    try:
        config = Config()
        orchestrator = DAGOrchestrator(config)
        
        print("🤖 Airflow DAG Generator")
        print("=" * 50)
        print(f"Input: {user_input.strip()}")
        print("=" * 50)
        
        # Generate the DAG
        result = orchestrator.generate_dag(
            user_input=user_input,
            output_file=output_file
        )
        
        if result.success:
            print("\n🎉 DAG Generation Successful!")
            print(f"DAG ID: {result.data['dag_id']}")
            if result.data.get('output_file'):
                print(f"Output File: {result.data['output_file']}")
            print("\nGenerated DAG Code:")
            print("-" * 50)
            print(result.data['dag_code'])
            return True
        else:
            print(f"❌ DAG Generation Failed: {result.error}")
            return False
            
    except Exception as e:
        print(f"❌ Error: {str(e)}")
        return False

def main():
    """Default main function with example usage"""
    # Example input from the user's request
    user_input = """
    Airflow I want to build a task that has 3 tasks and 3 external sensors. 
    It will be like [sensor1, sensor2, sensor3] >> task1 >> task2 >> task3. 
    The tasks will each be a template of the python operator. 
    can you give me the outline
    """
    
    return main_with_args(user_input, "generated_dag.py")

def interactive_mode():
    """Interactive mode for testing different inputs"""
    load_dotenv() 
    if not os.getenv('GOOGLE_API_KEY'):
        print("⚠️  Please set GOOGLE_API_KEY environment variable")
        print("   export GOOGLE_API_KEY='your-google-api-key'")
        return
    
    try:
        config = Config()
        orchestrator = DAGOrchestrator(config)
    except Exception as e:
        print(f"❌ Failed to initialize: {str(e)}")
        return
    
    print("🤖 Airflow DAG Generator - Interactive Mode")
    print("Type 'quit', 'exit', or 'q' to exit")
    print("=" * 50)
    
    while True:
        try:
            # Handle EOF gracefully
            try:
                user_input = input("\nDescribe your DAG requirements: ")
            except EOFError:
                print("\n👋 EOF detected, exiting...")
                break
            except KeyboardInterrupt:
                print("\n👋 Interrupted, exiting...")
                break
            
            # Clean and validate input
            user_input = user_input.strip() if user_input else ""
            
            if user_input.lower() in ['quit', 'exit', 'q', '']:
                if user_input.lower() in ['quit', 'exit', 'q']:
                    print("👋 Goodbye!")
                break
                
            if not user_input:
                print("⚠️  Please enter some DAG requirements")
                continue
            
            print(f"\n🔄 Generating DAG for: {user_input}")
            
            # Generate DAG with timeout protection
            try:
                result = orchestrator.preview_dag(user_input)
            except Exception as gen_error:
                print(f"❌ Generation error: {str(gen_error)}")
                print("💡 Try simplifying your request or check your API key")
                continue
            
            if result.success:
                print("✅ DAG generated successfully!")
                print("\nGenerated Code:")
                print("-" * 30)
                print(result.data['dag_code'][:2000] + "..." if len(result.data['dag_code']) > 2000 else result.data['dag_code'])
                
                # Safe save prompt
                try:
                    save = input("\n💾 Save to file? (y/n): ").strip().lower()
                except (EOFError, KeyboardInterrupt):
                    print("\n🔄 Continuing without saving...")
                    continue
                    
                if save == 'y':
                    try:
                        filename = input("Enter filename (default: generated_dag.py): ").strip()
                    except (EOFError, KeyboardInterrupt):
                        filename = "generated_dag.py"
                        print(f"Using default filename: {filename}")
                    
                    if not filename:
                        filename = "generated_dag.py"
                    
                    try:
                        with open(filename, 'w') as f:
                            f.write(result.data['dag_code'])
                        print(f"📄 Saved to {filename}")
                    except Exception as save_error:
                        print(f"❌ Save failed: {str(save_error)}")
            else:
                print(f"❌ Generation failed: {result.error}")
                print("💡 Try rephrasing your request or check the requirements format")
                
        except KeyboardInterrupt:
            print("\n👋 Goodbye!")
            break
        except EOFError:
            print("\n👋 EOF detected, goodbye!")
            break
        except Exception as e:
            print(f"❌ Unexpected error: {str(e)}")
            print("💡 Please try again or contact support if this persists")
            # Don't break on unexpected errors, just continue

def create_parser():
    """Create argument parser for command line interface"""
    parser = argparse.ArgumentParser(
        description="Airflow DAG Generator - Powered by Google AI",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py                                    # Run with example input
  python main.py --interactive                      # Interactive mode
  python main.py --input "Create a daily DAG"      # Generate from custom input
  python main.py -i "3 sensors >> bash task" -o my_dag.py  # Custom input and output

Requires GOOGLE_API_KEY environment variable to be set.
        """
    )
    
    parser.add_argument(
        '-i', '--input', 
        type=str,
        help='Custom DAG requirements input (overrides default example)'
    )
    
    parser.add_argument(
        '-o', '--output',
        type=str,
        help='Output filename for generated DAG (default: generated_dag.py)'
    )
    
    parser.add_argument(
        '--interactive',
        action='store_true',
        help='Launch interactive mode for testing multiple inputs'
    )
    
    return parser

if __name__ == "__main__":
    parser = create_parser()
    args = parser.parse_args()
    
    if args.interactive:
        interactive_mode()
    elif args.input:
        # Custom input via command line
        output_file = args.output if args.output else "generated_dag.py"
        success = main_with_args(args.input, output_file)
        sys.exit(0 if success else 1)
    else:
        # Default example
        success = main()
        sys.exit(0 if success else 1)