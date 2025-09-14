import aiohttp
import asyncio
import json
import logging
from typing import Dict, List
import time

from config import ANALYTICS_CONFIG

logger = logging.getLogger(__name__)


class AnalyticsClient:
    def __init__(self):
        self.base_url = ANALYTICS_CONFIG['base_url']
        self.retry_attempts = ANALYTICS_CONFIG['retry_attempts']
        self.session = None
        
    async def _get_session(self):
        if not self.session:
            connector = aiohttp.TCPConnector(limit=10, limit_per_host=5)
            timeout = aiohttp.ClientTimeout(total=30)
            self.session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        return self.session
    
    async def send_batch(self, batch: List[Dict]) -> bool:
        if not batch:
            return True
        
        for attempt in range(self.retry_attempts):
            try:
                success = await self._send_batch_attempt(batch)
                if success:
                    return True
                
                
            except Exception as e:
                logger.error(f"Attempt {attempt + 1} failed: {e}")
                if attempt < self.retry_attempts - 1:
                    await asyncio.sleep(2 ** attempt)
        logger.error("All retry attempts exhausted")
        return False
    
    async def _send_batch_attempt(self, batch: List[Dict]) -> bool:
        
        session = await self._get_session()
        
        try:
            async with session.post(
                f"{self.base_url}/analytics/data",
                json={'records': batch},
                headers={'Content-Type': 'application/json'}
            ) as response:
                
                if response.status == 200:
                    logger.info(f"Successfully sent {len(batch)} records via JSON")
                    return True
                else:
                    logger.warning(f"JSON upload failed with status {response.status}")
                    
        except Exception as e:
            logger.warning(f"JSON upload failed: {e}")
        
        # try CSV upload
        try:
            csv_data = self._convert_to_csv(batch)
            
            data = aiohttp.FormData()
            data.add_field('file', csv_data, filename='analytics_data.csv', 
                          content_type='text/csv')
            
            async with session.post(
                f"{self.base_url}/analytics/upload",
                data=data
            ) as response:
                
                if response.status == 200:
                    logger.info(f"Successfully sent {len(batch)} records via CSV")
                    return True
                else:
                    logger.error(f"CSV upload failed with status {response.status}")
                    
        except Exception as e:
            logger.error(f"CSV upload failed: {e}")
        
        return False
    
    def _convert_to_csv(self, batch: List[Dict]) -> str:
        
        import io
        import csv
        
        output = io.StringIO()
        
        if not batch:
            return ""
        
        rows = []
        for record in batch:
            row = {
                'id': record.get('id'),
                'timestamp': record.get('timestamp'),
                'customer_count': len(record.get('customer_data', [])),
                'inventory_count': len(record.get('inventory_data', [])),
                'processed_at': record.get('summary', {}).get('processed_at')
            }
            rows.append(row)
        
        if rows:
            writer = csv.DictWriter(output, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        
        return output.getvalue()
    
    async def close(self):
       
        if self.session:
            await self.session.close()

