import pandas as pd
import logging
from typing import Dict, List, Tuple

class DataQualityChecker:
    """Class for data quality checks."""
    
    @staticmethod
    def check_completeness(df: pd.DataFrame, required_columns: List[str]) -> Dict[str, float]:
        """
        Check completeness of required columns.
        Returns completeness percentage for each column.
        """
        results = {}
        for col in required_columns:
            if col in df.columns:
                null_count = df[col].isnull().sum()
                total_count = len(df)
                completeness = ((total_count - null_count) / total_count * 100) if total_count > 0 else 0
                results[col] = completeness
            else:
                results[col] = 0.0
        
        return results
    
    @staticmethod
    def check_uniqueness(df: pd.DataFrame, unique_columns: List[str]) -> Dict[str, float]:
        """
        Check uniqueness of specified columns.
        Returns uniqueness percentage for each column.
        """
        results = {}
        for col in unique_columns:
            if col in df.columns:
                unique_count = df[col].nunique()
                total_count = len(df)
                uniqueness = (unique_count / total_count * 100) if total_count > 0 else 0
                results[col] = uniqueness
            else:
                results[col] = 0.0
        
        return results
    
    @staticmethod
    def validate_ranges(df: pd.DataFrame, range_checks: Dict[str, Tuple[float, float]]) -> Dict[str, bool]:
        """
        Validate that numeric columns are within expected ranges.
        """
        results = {}
        for col, (min_val, max_val) in range_checks.items():
            if col in df.columns:
                # Convert to numeric, coercing errors
                numeric_series = pd.to_numeric(df[col], errors='coerce')
                within_range = numeric_series.between(min_val, max_val).all() | numeric_series.isna().all()
                results[col] = bool(within_range)
            else:
                results[col] = False
        
        return results
    
    @staticmethod
    def check_consistency(df_bronze: pd.DataFrame, df_silver: pd.DataFrame) -> Dict[str, bool]:
        """
        Check consistency between Bronze and Silver layers.
        """
        checks = {}
        
        # Check 1: Row count shouldn't decrease significantly
        bronze_count = len(df_bronze)
        silver_count = len(df_silver)
        checks['row_count_consistent'] = silver_count >= (bronze_count * 0.95)  # Allow 5% loss
        
        # Check 2: All IDs from Bronze should be in Silver
        if 'id' in df_bronze.columns and 'id' in df_silver.columns:
            bronze_ids = set(df_bronze['id'].dropna().astype(str))
            silver_ids = set(df_silver['id'].dropna().astype(str))
            missing_ids = bronze_ids - silver_ids
            checks['all_ids_present'] = len(missing_ids) == 0
        
        return checks