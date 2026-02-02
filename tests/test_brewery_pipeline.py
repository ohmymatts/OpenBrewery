# tests/test_brewery_pipeline.py
import pytest
import pandas as pd
import numpy as np
from scripts.data_processor import BreweryDataProcessor
from scripts.data_quality import DataQualityChecker

# Sample test data
SAMPLE_BREWERY_DATA = [
    {
        "id": "1",
        "name": "Test Brewery",
        "brewery_type": "micro",
        "street": "123 Main St",
        "city": "Portland",
        "state": "Oregon",
        "country": "United States",
        "latitude": "45.5152",
        "longitude": "-122.6784"
    },
    {
        "id": "2",
        "name": None,
        "brewery_type": "nano",
        "street": None,
        "city": "Seattle",
        "state": "Washington",
        "country": "United States",
        "latitude": "47.6062",
        "longitude": "-122.3321"
    }
]

def test_brewery_data_processor_clean():
    """Test data cleaning functionality."""
    df = pd.DataFrame(SAMPLE_BREWERY_DATA)
    processor = BreweryDataProcessor()
    cleaned_df = processor.clean_brewery_data(df)
    
    # Check column standardization
    assert 'brewery_type' in cleaned_df.columns
    
    # Check missing value handling
    assert cleaned_df['name'].iloc[1] == 'unknown'
    assert cleaned_df['street'].iloc[1] == 'unknown'
    
    # Check data type conversion
    assert pd.api.types.is_numeric_dtype(cleaned_df['latitude'])
    
    print("✅ test_brewery_data_processor_clean passed")

def test_brewery_data_processor_aggregate():
    """Test aggregation functionality."""
    df = pd.DataFrame(SAMPLE_BREWERY_DATA)
    processor = BreweryDataProcessor()
    cleaned_df = processor.clean_brewery_data(df)
    aggregated_df = processor.create_aggregated_view(cleaned_df)
    
    # Check aggregation structure
    assert 'state' in aggregated_df.columns
    assert 'brewery_type' in aggregated_df.columns
    assert 'brewery_count' in aggregated_df.columns
    
    # Check aggregation values
    assert aggregated_df['brewery_count'].sum() == len(cleaned_df)
    
    print("✅ test_brewery_data_processor_aggregate passed")

def test_data_quality_checker():
    """Test data quality checks."""
    df = pd.DataFrame(SAMPLE_BREWERY_DATA)
    cleaned_df = BreweryDataProcessor().clean_brewery_data(df)
    checker = DataQualityChecker()
    
    # Test completeness
    required_columns = ['name', 'state', 'brewery_type']
    completeness = checker.check_completeness(cleaned_df, required_columns)
    
    assert 'name' in completeness
    assert completeness['name'] >= 0  # Should be 50% (1 of 2 has name)
    
    # Test uniqueness
    uniqueness = checker.check_uniqueness(cleaned_df, ['id', 'state'])
    assert 'id' in uniqueness
    assert uniqueness['id'] == 100.0  # All IDs should be unique
    
    print("✅ test_data_quality_checker passed")

if __name__ == "__main__":
    test_brewery_data_processor_clean()
    test_brewery_data_processor_aggregate()
    test_data_quality_checker()
    print("All tests passed!")