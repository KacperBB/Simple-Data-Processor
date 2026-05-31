import pandas as pd
import numpy as np
from dataclasses import dataclass
from typing import List, Dict, Any, Optional

ErrorLogEntry = Dict[str, Any]

@dataclass
class CheckDataResults:
    data: pd.DataFrame
    error_log: List[ErrorLogEntry]

def check_data(csv_dataframe: pd.DataFrame, schema: Optional[List[Dict[str, Any]]] = None) -> CheckDataResults:
    error_log: List[ErrorLogEntry] = []
    df = csv_dataframe.copy()

    # --- Date check ---
    if "date" in df.columns:
        original_dates = df["date"].astype(str)
        df["date"] = pd.to_datetime(original_dates, errors="coerce")
        invalid_dates = df["date"].isna() & original_dates.notna()

        for idx in df.loc[invalid_dates].index:
            error_log.append({
                "row_index": int(idx),
                "column": "date",
                "value": original_dates.loc[idx],
                "error": "invalid date format"
            })
        df = df.loc[~invalid_dates]
    else:
        error_log.append({"column": "date", "error": "missing column"})

    # --- device check ---
    if "device" in df.columns:
        df["device"] = df["device"].astype(str)
    else:
        error_log.append({"column": "device", "error": "missing column"})

    # --- failure check ---
    if "failure" in df.columns:
        raw_failures = df["failure"]
        df["failure"] = raw_failures.map({
            "0": False, "1": True, 0: False, 1: True,
            "False": False, "True": True, False: False, True: True,
        })
        invalid_failures = df["failure"].isna() & raw_failures.notna()
        for idx in df.loc[invalid_failures].index:
            error_log.append({
                "row_index": int(idx),
                "column": "failure",
                "value": raw_failures.loc[idx],
                "error": "invalid failure format"
            })
        df = df.loc[~invalid_failures]
    else:
        error_log.append({"column": "failure", "error": "missing column"})

    # --- numeric check ---
    numeric_columns = {
        "metric1": "float32", "metric2": "int32", "metric3": "int32",
        "metric4": "int32", "metric5": "int32", "metric6": "float32",
        "metric7": "int32", "metric8": "int32", "metric9": "int32",
    }

    for column, dtype in numeric_columns.items():
        if column not in df.columns:
            error_log.append({"column": column, "error": "missing column"})
            continue
        raw_values = df[column]
        converted = pd.to_numeric(raw_values, errors="coerce")
        invalid_values = converted.isna() & raw_values.notna()
        
        for idx in df.loc[invalid_values].index:
            error_log.append({
                "row_index": int(idx),
                "column": column,
                "value": raw_values.loc[idx],
                "error": f"invalid {column} format"
            })
    
        df = df.loc[~invalid_values]
        df[column] = converted.astype(dtype, errors="ignore")

    return CheckDataResults(data=df, error_log=error_log)


def profile_data_stream(df_chunk: pd.DataFrame, last_values_state: Dict[str, float]) -> pd.DataFrame:
    df = df_chunk.copy()
    
    if 'metric7' in df.columns and 'metric8' in df.columns:
        df = df.drop(columns=['metric8'])
    df = df.sort_values(by=['device', 'date'])

    deltas = []
    for idx, row in df.iterrows():
        dev = row['device']
        val = row['metric1']
        
        if dev in last_values_state:
            prev_val = last_values_state[dev]
            if val >= prev_val:
                deltas.append(val - prev_val)
            else:
                deltas.append(val)
        else:
            deltas.append(0.0)
            
        last_values_state[dev] = val
        
    df['metric1_daily_delta'] = pd.Series(deltas, index=df.index).astype('float32')

    if 'metric2' in df.columns:
        df['error_severity_level'] = pd.cut(
            df['metric2'],
            bins=[-1, 0, 100, np.inf],
            labels=['Normal', 'Warning_Log', 'Critical_Fault']
        )

    return df 