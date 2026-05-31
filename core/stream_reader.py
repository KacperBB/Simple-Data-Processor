from pathlib import Path
import pandas as pd
from typing import Generator, Dict, Any, Optional, Tuple, Union, List

from .preprocessor import check_data, profile_data_stream, ErrorLogEntry

StreamItem = Union[pd.DataFrame, List[ErrorLogEntry]]

class LoadData:
    def __init__(self, filename: Path, schema: Optional[Dict[str, str]] = None):
        self.filename = filename
        self.schema = schema
        self._device_state: Dict[str, float] = {}
    
    def read_metric_data_file(self) -> Generator[Tuple[str, StreamItem], None, None]:
        if not self.filename.exists():
            raise FileNotFoundError(self.filename)

        accumulated_errors: List[ErrorLogEntry] = []
        
        for chunk in pd.read_csv(self.filename, chunksize=1000):
            result = check_data(chunk, self.schema)
            accumulated_errors.extend(result.error_log)
            profiled_data = profile_data_stream(result.data, self._device_state)
            
            yield ("data", profiled_data)

        yield ("errors", accumulated_errors)