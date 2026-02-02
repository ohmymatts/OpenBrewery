"""Integration tests for the brewery pipeline."""
import pytest
import pandas as pd
import json
from datetime import datetime
from scripts.data_processor import BreweryDataProcessor
from scripts.data_quality import DataQualityChecker
import tempfile
import os

class TestPipelineIntegration:
    """Integration tests for the complete pipeline."""
    
    @pytest.fixture
    def sample_raw_data(self):
        """Sample raw API response data."""
        return [
            {
                "id": "1",
                "name": "Brewery A",
                "brewery_type": "micro",
                "street": "123 Main St",
                "city": "Portland",
                "state": "Oregon",
                "country": "United States",
                "latitude": "45.5152",
                "longitude": "-122.6784",
                "website_url": "http://example.com",
                "phone": "123-456-7890"
            },
            {
                "id": "2",
                "name": "Brewery B",
                "brewery_type": "nano",
                "street": None,
                "city": "Seattle",
                "state": "Washington",
                "country": "United States",
                "latitude": "47.6062",
                "longitude": "-122.3321",
                "website_url": None,
                "phone": None
            },
            {
                "id": "3",
                "name": "Brewery C",
                "brewery_type": "regional",
                "street": "456 Oak Ave",
                "city": "Denver",
                "state": "Colorado",
                "country": "United States",
                "latitude": "39.7392",
                "longitude": "-104.9903",
                "website_url": "http://breweryc.com",
                "phone": "987-654-3210"
            }
        ]
    
    @pytest.fixture
    def bronze_layer_data(self, sample_raw_data):
        """Simulate bronze layer data with metadata."""
        return {
            "metadata": {
                "extraction_timestamp": datetime.now().isoformat(),
                "total_records": len(sample_raw_data),
                "source": "openbrewerydb_api",
                "execution_date": "2024-01-01"
            },
            "data": sample_raw_data
        }
    
    def test_bronze_to_silver_transformation(self, bronze_layer_data):
        """Test complete transformation from bronze to silver."""
        processor = BreweryDataProcessor()
        
        # Extract data from bronze layer
        raw_data = bronze_layer_data["data"]
        df_raw = pd.DataFrame(raw_data)
        
        # Clean data (silver layer transformation)
        df_silver = processor.clean_brewery_data(df_raw)
        
        # Assertions
        assert len(df_silver) == len(raw_data)
        assert "id" in df_silver.columns
        assert "brewery_type" in df_silver.columns
        assert "state" in df_silver.columns
        assert df_silver["name"].isna().sum() == 0  # No null names
        assert df_silver["state"].isna().sum() == 0  # No null states
        
        # Check data types
        assert pd.api.types.is_numeric_dtype(df_silver["latitude"])
        assert pd.api.types.is_string_dtype(df_silver["brewery_type"])
        
        print("✅ test_bronze_to_silver_transformation passed")
    
    def test_silver_to_gold_aggregation(self, bronze_layer_data):
        """Test aggregation from silver to gold layer."""
        processor = BreweryDataProcessor()
        
        # Create silver layer data
        raw_data = bronze_layer_data["data"]
        df_silver = processor.clean_brewery_data(pd.DataFrame(raw_data))
        
        # Create gold layer aggregation
        df_gold = processor.create_aggregated_view(df_silver)
        
        # Assertions
        expected_columns = ["state", "brewery_type", "brewery_count"]
        for col in expected_columns:
            assert col in df_gold.columns
        
        # Check aggregation logic
        total_breweries = df_gold["brewery_count"].sum()
        assert total_breweries == len(df_silver)
        
        # Check that each brewery appears once in aggregation
        unique_states = df_silver["state"].nunique()
        unique_types = df_silver["brewery_type"].nunique()
        max_possible_aggregations = unique_states * unique_types
        assert len(df_gold) <= max_possible_aggregations
        
        print("✅ test_silver_to_gold_aggregation passed")
    
    def test_data_quality_through_layers(self, bronze_layer_data):
        """Test data quality checks across all layers."""
        checker = DataQualityChecker()
        processor = BreweryDataProcessor()
        
        # Process through all layers
        raw_data = bronze_layer_data["data"]
        df_raw = pd.DataFrame(raw_data)
        df_silver = processor.clean_brewery_data(df_raw)
        df_gold = processor.create_aggregated_view(df_silver)
        
        # Check bronze layer
        bronze_required = ["id", "name", "state", "country"]
        bronze_completeness = checker.check_completeness(df_raw, bronze_required)
        assert all(completeness > 0 for completeness in bronze_completeness.values())
        
        # Check silver layer
        silver_required = ["id", "name", "brewery_type", "state", "country"]
        silver_completeness = checker.check_completeness(df_silver, silver_required)
        assert all(completeness >= 80 for completeness in silver_completeness.values())
        
        # Check uniqueness
        silver_uniqueness = checker.check_uniqueness(df_silver, ["id"])
        assert silver_uniqueness["id"] == 100.0  # All IDs should be unique
        
        # Check gold layer structure
        assert "brewery_count" in df_gold.columns
        assert df_gold["brewery_count"].min() >= 1
        
        print("✅ test_data_quality_through_layers passed")
    
    def test_file_io_simulation(self, bronze_layer_data, tmp_path):
        """Test file read/write simulation for all layers."""
        processor = BreweryDataProcessor()
        
        # Create temporary directories for each layer
        bronze_dir = tmp_path / "bronze"
        silver_dir = tmp_path / "silver"
        gold_dir = tmp_path / "gold"
        
        bronze_dir.mkdir()
        silver_dir.mkdir()
        gold_dir.mkdir()
        
        # Write bronze layer
        bronze_file = bronze_dir / "breweries.json"
        with open(bronze_file, 'w') as f:
            json.dump(bronze_layer_data, f, indent=2)
        
        # Read bronze layer
        with open(bronze_file, 'r') as f:
            loaded_bronze = json.load(f)
        
        assert loaded_bronze["metadata"]["total_records"] == len(bronze_layer_data["data"])
        
        # Create and write silver layer
        df_silver = processor.clean_brewery_data(pd.DataFrame(loaded_bronze["data"]))
        silver_file = silver_dir / "breweries.parquet"
        df_silver.to_parquet(silver_file, engine='pyarrow')
        
        # Read silver layer
        loaded_silver = pd.read_parquet(silver_file)
        assert len(loaded_silver) == len(df_silver)
        
        # Create and write gold layer
        df_gold = processor.create_aggregated_view(loaded_silver)
        gold_file = gold_dir / "breweries_aggregated.parquet"
        df_gold.to_parquet(gold_file, engine='pyarrow')
        
        # Read gold layer
        loaded_gold = pd.read_parquet(gold_file)
        assert len(loaded_gold) == len(df_gold)
        
        print("✅ test_file_io_simulation passed")
    
    def test_error_handling(self):
        """Test error handling in data processing."""
        processor = BreweryDataProcessor()
        checker = DataQualityChecker()
        
        # Test with empty data
        empty_df = pd.DataFrame()
        
        # Should handle empty DataFrame gracefully
        cleaned_empty = processor.clean_brewery_data(empty_df)
        assert len(cleaned_empty) == 0
        
        # Test with missing required columns
        incomplete_data = [{"id": "1", "name": "Test"}]
        incomplete_df = pd.DataFrame(incomplete_data)
        
        # Should still process without error
        cleaned_incomplete = processor.clean_brewery_data(incomplete_df)
        assert "brewery_type" in cleaned_incomplete.columns
        
        # Test data quality checks with incomplete data
        completeness = checker.check_completeness(incomplete_df, ["id", "name", "state"])
        assert completeness["state"] == 0.0  # State is missing
        
        print("✅ test_error_handling passed")

if __name__ == "__main__":
    test_integration = TestPipelineIntegration()
    
    # Run all tests
    sample_data = test_integration.sample_raw_data()
    bronze_data = test_integration.bronze_layer_data(sample_data)
    
    test_integration.test_bronze_to_silver_transformation(bronze_data)
    test_integration.test_silver_to_gold_aggregation(bronze_data)
    test_integration.test_data_quality_through_layers(bronze_data)
    
    # Create temporary directory for file IO test
    import tempfile
    with tempfile.TemporaryDirectory() as tmp_dir:
        class TempPath:
            def __init__(self, path):
                self.path = path
            def __truediv__(self, other):
                return TempPath(os.path.join(self.path, other))
            def mkdir(self):
                os.makedirs(self.path, exist_ok=True)
        
        temp_path = TempPath(tmp_dir)
        test_integration.test_file_io_simulation(bronze_data, temp_path)
    
    test_integration.test_error_handling()
    
    print("\n🎉 All integration tests passed!")