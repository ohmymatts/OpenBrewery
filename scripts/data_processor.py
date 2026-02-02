import pandas as pd
import numpy as np
from typing import List, Dict, Any
import logging

class BreweryDataProcessor:
    """Utility class for processing brewery data."""
    
    @staticmethod
    def clean_brewery_data(df: pd.DataFrame) -> pd.DataFrame:
        """
        Clean and standardize brewery data.
        """
        # Make a copy
        df_clean = df.copy()
        
        # Standardize column names
        df_clean.columns = [col.lower().replace(' ', '_') for col in df_clean.columns]
        
        # Handle missing values
        string_columns = ['name', 'brewery_type', 'street', 'city', 'state', 'country']
        for col in string_columns:
            if col in df_clean.columns:
                df_clean[col] = df_clean[col].fillna('unknown')
        
        # Standardize brewery types
        if 'brewery_type' in df_clean.columns:
            df_clean['brewery_type'] = (
                df_clean['brewery_type']
                .str.lower()
                .str.strip()
                .replace({'micro': 'microbrewery', 'nano': 'nanobrewery'})
            )
        
        # Convert coordinates to numeric
        numeric_columns = ['latitude', 'longitude']
        for col in numeric_columns:
            if col in df_clean.columns:
                df_clean[col] = pd.to_numeric(df_clean[col], errors='coerce')
        
        # Add derived columns
        if all(col in df_clean.columns for col in ['latitude', 'longitude']):
            df_clean['has_coordinates'] = df_clean['latitude'].notna() & df_clean['longitude'].notna()
        
        # Ensure proper data types
        if 'id' in df_clean.columns:
            df_clean['id'] = df_clean['id'].astype(str)
        
        return df_clean
    
    @staticmethod
    def create_aggregated_view(df: pd.DataFrame) -> pd.DataFrame:
        """
        Create aggregated view of breweries by type and location.
        """
        if 'brewery_type' not in df.columns or 'state' not in df.columns:
            raise ValueError("DataFrame must contain 'brewery_type' and 'state' columns")
        
        # Group by state and brewery type
        aggregated = df.groupby(['state', 'brewery_type']).agg({
            'id': 'count',
            'name': lambda x: list(x)[:3],  # First 3 names as sample
            'city': lambda x: list(pd.Series(x).unique())[:3]  # First 3 unique cities
        }).reset_index()
        
        aggregated = aggregated.rename(columns={
            'id': 'brewery_count',
            'name': 'sample_breweries',
            'city': 'sample_cities'
        })
        
        # Sort by count descending
        aggregated = aggregated.sort_values(['brewery_count'], ascending=False)
        
        return aggregated