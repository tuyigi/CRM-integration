import pytest
import aiohttp
from aioresponses import aioresponses
from analytics_client import AnalyticsClient


class TestAnalyticsClient:
    
    @pytest.fixture
    def client(self):
        return AnalyticsClient()
    
    @pytest.fixture
    def sample_batch(self):
        return [
            {
                'id': 'merge-1',
                'timestamp': 1234567890,
                'customer_data': [{'id': '1', 'name': 'John'}],
                'inventory_data': [{'product_id': '1', 'name': 'Product'}],
                'summary': {'total_customers': 1, 'total_products': 1}
            }
        ]
    
    @pytest.mark.asyncio
    async def test_successful_json_upload(self, client, sample_batch):
        """Test successful JSON upload"""
        with aioresponses() as mock:
            mock.post(
                'http://localhost:3000/analytics/data',
                status=200,
                payload={'status': 'success'}
            )
            
            result = await client.send_batch(sample_batch)
            assert result is True
    
    @pytest.mark.asyncio
    async def test_json_failure_csv_fallback(self, client, sample_batch):
        with aioresponses() as mock:
            mock.post(
                'http://localhost:3000/analytics/data',
                status=500
            )
            
            
            mock.post(
                'http://localhost:3000/analytics/upload',
                status=200,
                payload={'status': 'success'}
            )
            
            result = await client.send_batch(sample_batch)
            assert result is True
    
    @pytest.mark.asyncio
    async def test_retry_logic(self, client, sample_batch):
        """Test retry logic on failures"""
        with aioresponses() as mock:
            
            mock.post(
                'http://localhost:3000/analytics/data',
                status=500
            )
            mock.post(
                'http://localhost:3000/analytics/upload',
                status=500
            )
            
            
            for _ in range(4):
                mock.post(
                    'http://localhost:3000/analytics/data',
                    status=500
                )
                mock.post(
                    'http://localhost:3000/analytics/upload',
                    status=500
                )
            
            result = await client.send_batch(sample_batch)
            assert result is False 
    
    def test_csv_conversion(self, client, sample_batch):
        csv_data = client._convert_to_csv(sample_batch)
        
        assert 'id,timestamp,customer_count,inventory_count' in csv_data
        assert 'merge-1,1234567890,1,1' in csv_data
