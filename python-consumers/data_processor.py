import asyncio
import hashlib
import json
import time
from collections import defaultdict, deque
from typing import Dict, List, Optional
import logging

logger = logging.getLogger(__name__)


class DataProcessor:
    """Processes and merges customer and inventory data"""
    
    def __init__(self, batch_size: int = 50, max_wait_time: int = 30):
        self.batch_size = batch_size
        self.max_wait_time = max_wait_time
        
        
        self.customer_data = {}
        self.inventory_data = {}
        self.processed_checksums = set()  
        
        self.stats = {
            'customers_processed': 0,
            'inventory_processed': 0,
            'merged_records': 0,
            'duplicates_filtered': 0
        }
        
        self.merge_queue = asyncio.Queue()
        
    async def add_customer_data(self, customer: Dict):
        customer_id = customer.get('id')
        if not customer_id:
            logger.warning("Customer data missing ID, skipping")
            return
            
        checksum = customer.get('checksum')
        if checksum and checksum in self.processed_checksums:
            self.stats['duplicates_filtered'] += 1
            logger.debug(f"Duplicate customer data filtered: {customer_id}")
            return
            
        self.customer_data[customer_id] = customer
        if checksum:
            self.processed_checksums.add(checksum)
            
        self.stats['customers_processed'] += 1
        
        
        await self._check_for_merge_opportunities()
    
    async def add_inventory_data(self, product: Dict):
        """Add inventory data to processing buffer"""
        product_id = product.get('product_id')
        if not product_id:
            logger.warning("Product data missing ID, skipping")
            return
            
        
        checksum = product.get('checksum')
        if checksum and checksum in self.processed_checksums:
            self.stats['duplicates_filtered'] += 1
            logger.debug(f"Duplicate product data filtered: {product_id}")
            return
            
        self.inventory_data[product_id] = product
        if checksum:
            self.processed_checksums.add(checksum)
            
        self.stats['inventory_processed'] += 1
        
        
        await self._check_for_merge_opportunities()
    
    async def _check_for_merge_opportunities(self):

        if self.customer_data and self.inventory_data:
            merged_record = self._create_merged_record()
            await self.merge_queue.put(merged_record)
    
    def _create_merged_record(self) -> Dict:
        customer_sample = list(self.customer_data.values())[:10]
        inventory_sample = list(self.inventory_data.values())[:20]
        
        merged_record = {
            'id': self._generate_merge_id(),
            'timestamp': time.time(),
            'customer_data': customer_sample,
            'inventory_data': inventory_sample,
            'summary': {
                'total_customers': len(customer_sample),
                'total_products': len(inventory_sample),
                'processed_at': time.time()
            }
        }
        
        self.stats['merged_records'] += 1
        return merged_record
    
    def _generate_merge_id(self) -> str:
        content = f"{time.time()}_{len(self.customer_data)}_{len(self.inventory_data)}"
        return hashlib.md5(content.encode()).hexdigest()[:16]
    
    async def get_merged_batch(self) -> List[Dict]:
        batch = []
        timeout = time.time() + 10  
        
        while len(batch) < self.batch_size and time.time() < timeout:
            try:
                record = await asyncio.wait_for(self.merge_queue.get(), timeout=1)
                batch.append(record)
            except asyncio.TimeoutError:
                break
        
        return batch
    
    async def get_stats(self) -> Dict:
        return {
            **self.stats,
            'queue_size': self.merge_queue.qsize(),
            'customer_buffer_size': len(self.customer_data),
            'inventory_buffer_size': len(self.inventory_data)
        }
