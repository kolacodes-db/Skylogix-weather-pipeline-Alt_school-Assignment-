#!/usr/bin/env python
"""
Run Skylogix Weather Pipeline with correct environment
"""

import sys
import subprocess
import os

def check_imports():
    """Check if required modules are installed"""
    required_modules = ['pymongo', 'requests', 'psycopg2']
    missing = []
    
    for module in required_modules:
        try:
            __import__(module)
            print(f"✓ {module} is installed")
        except ImportError:
            print(f"✗ {module} is NOT installed")
            missing.append(module)
    
    return missing

def install_missing(missing_modules):
    """Install missing modules"""
    if not missing_modules:
        return True
    
    print(f"\nInstalling missing modules: {', '.join(missing_modules)}")
    try:
        subprocess.check_call([sys.executable, "-m", "pip", "install"] + missing_modules)
        return True
    except Exception as e:
        print(f"Installation failed: {e}")
        return False

def run_pipeline():
    """Run the weather pipeline"""
    print("\nRunning Skylogix Weather Pipeline...")
    print("=" * 60)
    
    try:
        # Import and run the ingestor
        sys.path.insert(0, 'scripts')
        from weather_ingestor import main as run_ingestor
        
        # Run it
        success_count = run_ingestor()
        
        if success_count > 0:
            print(f"\n✓ Successfully processed {success_count} cities")
            return True
        else:
            print("\n✗ Failed to process any cities")
            return False
            
    except Exception as e:
        print(f"\n✗ Error running pipeline: {e}")
        return False

def main():
    """Main function"""
    print("Skylogix Weather Pipeline - Environment Check")
    print("=" * 60)
    
    # Show current Python info
    print(f"Python executable: {sys.executable}")
    print(f"Python version: {sys.version}\n")
    
    # Check imports
    missing = check_imports()
    
    if missing:
        if not install_missing(missing):
            print("\nPlease install missing modules manually:")
            print(f"pip install {' '.join(missing)}")
            return
    
    # Run pipeline
    if run_pipeline():
        print("\n" + "=" * 60)
        print("PIPELINE COMPLETED SUCCESSFULLY!")
        print("=" * 60)
    else:
        print("\n" + "=" * 60)
        print("PIPELINE FAILED")
        print("=" * 60)

if __name__ == "__main__":
    main()