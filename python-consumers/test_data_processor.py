import pytest
import asyncio
from unittest.mock import AsyncMock, Mock
from data_processor import DataProcessor


class TestDataProcessor:
    
    @pytest.fixture
    async def processor(self):
        return DataProcessor(batch_size=2, max_wait_time=10)
    
    @pytest.mark.asyncio
    async def test_add_customer_data(self, processor):
        customer = {
            'id': 'customer-1',
            'name': 'Gilbert Tuyishime',
            'email': 'giltuyishime@gmail.com',
            'checksum': 'gilbert234567'
        }
        
        await processor.add_customer_data(customer)
        
        assert processor.stats['customers_processed'] == 1
        assert 'customer-1' in processor.customer_data
        assert 'gilbert234567' in processor.processed_checksums
    
    @pytest.mark.asyncio
    async def test_duplicate_filtering(self, processor):
        customer = {
            'id': 'customer-1',
            'name': 'Gilbert Tuyishime',
            'checksum': 'gilbert234567'
        }
        
        
        await processor.add_customer_data(customer)
        await processor.add_customer_data(customer)
        
        assert processor.stats['customers_processed'] == 1
        assert processor.stats['duplicates_filtered'] == 1
    
    @pytest.mark.asyncio
    async def test_add_inventory_data(self, processor):
        product = {
            'product_id': 'prod-1',
            'name': 'Test Product',
            'stock_level': 100,
            'checksum': 'def456'
        }
        
        await processor.add_inventory_data(product)
        
        assert processor.stats['inventory_processed'] == 1
        assert 'prod-1' in processor.inventory_data
        assert 'def456' in processor.processed_checksums
    
    @pytest.mark.asyncio 
    async def test_merge_creation(self, processor):
        customer = {
            'id': 'customer-1',
            'name': 'Gilbert Tuyishime',
            'email': 'giltuyishime@gmail.com'
        }
        await processor.add_customer_data(customer)
        
        
        product = {
            'product_id': 'prod-1', 
            'name': 'Test Product',
            'stock_level': 50
        }
        await processor.add_inventory_data(product)
        
        
        batch = await processor.get_merged_batch()
        
        assert len(batch) > 0
        merged_record = batch[0]
        assert 'customer_data' in merged_record
        assert 'inventory_data' in merged_record
        assert 'summary' in merged_record
        assert merged_record['summary']['total_customers'] == 1
        assert merged_record['summary']['total_products'] == 1
    
    @pytest.mark.asyncio
    async def test_stats_tracking(self, processor):
        """Test statistics tracking"""
        
        await processor.add_customer_data({'id': '1', 'name': 'Customer 1'})
        await processor.add_inventory_data({'product_id': '1', 'name': 'Product 1'})
        
        stats = await processor.get_stats()
        
        assert stats['customers_processed'] == 1
        assert stats['inventory_processed'] == 1
        assert 'queue_size' in stats
        assert 'customer_buffer_size' in stats
        assert 'inventory_buffer_size' in stats
