from pathlib import Path
import pandas as pd
from core.stream_reader import LoadData

BASE_DIR = Path(__file__).resolve().parent
DATA_PATH = BASE_DIR / 'predictive_maintenance_dataset.csv'

def main():
    loader = LoadData(filename=DATA_PATH)
    
    total_rows = 0
    total_failures = 0
    critical_faults_count = 0
    
    for event_type, payload in loader.read_metric_data_file():
        if event_type == "data":
            total_rows += len(payload)
            total_failures += payload['failure'].sum()
            
            if 'error_severity_level' in payload.columns:
                critical_faults_count += (payload['error_severity_level'] == 'Critical_Fault').sum()
                
            print(f"Progress: {total_rows}", end="\r")
            
        elif event_type == "errors":
            print(f"\n REPORT ")
            print(f"Success records: {total_rows}")
            print(f"Number of failures: {total_failures}")
            print(f"Critical Errors: {critical_faults_count}")
            print(f"Schema Errors: {len(payload)}")
            
            if len(payload) > 0:
                print("\n Errors:")
                for err in payload:
                    print(f" -> ROW {err.get('row_index')}: COLUMN '{err.get('column')}' VALUE '{err.get('value')}' - REASON: {err.get('error')}")

if __name__ == "__main__":
    main()