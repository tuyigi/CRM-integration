import asyncio
import json
import logging
import signal
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional

from kafka import KafkaConsumer
from kafka.errors import KafkaError

from config import KAFKA_CONFIG, ANALYTICS_CONFIG, LOGGING_CONFIG
from data_processor import DataProcessor
from analytics_client import AnalyticsClient


logging.basicConfig(**LOGGING_CONFIG)
logger = logging.getLogger(__name__)


class ConsumerManager:
    
    def __init__(self):
        self.consumers = {}
        self.data_processor = DataProcessor()
        self.analytics_client = AnalyticsClient()
        self.executor = ThreadPoolExecutor(max_workers=4)
        self.running = False
        
    async def start(self):
        self.running = True
        logger.info("Starting consumer manager...")
        
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        tasks = [
            asyncio.create_task(self._run_customer_consumer()),
            asyncio.create_task(self._run_inventory_consumer()),
            asyncio.create_task(self._run_data_merger()),
            asyncio.create_task(self._run_health_server())
        ]
        
        try:
            await asyncio.gather(*tasks)
        except KeyboardInterrupt:
            logger.info("Received shutdown signal")
        finally:
            await self.stop()
    
    async def _run_customer_consumer(self):
        
        consumer = KafkaConsumer(
            'customer_data',
            **KAFKA_CONFIG,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        logger.info("Started customer consumer")
        
        try:
            while self.running:
                message_batch = consumer.poll(timeout_ms=1000, max_records=50)
                
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        await self._process_customer_message(message.value)
                        
        except Exception as e:
            logger.error(f"Error in customer consumer: {e}")
        finally:
            consumer.close()
    
    async def _run_inventory_consumer(self):
        consumer = KafkaConsumer(
            'inventory_data',
            **KAFKA_CONFIG,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        logger.info("Started inventory consumer")
        
        try:
            while self.running:
                message_batch = consumer.poll(timeout_ms=1000, max_records=100)
                
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        await self._process_inventory_message(message.value)
                        
        except Exception as e:
            logger.error(f"Error in inventory consumer: {e}")
        finally:
            consumer.close()
    
    async def _process_customer_message(self, customer_data: Dict):
        try:
            await self.data_processor.add_customer_data(customer_data)
            logger.debug(f"Processed customer: {customer_data.get('id')}")
            
        except Exception as e:
            logger.error(f"Failed to process customer {customer_data.get('id')}: {e}")
    
    async def _process_inventory_message(self, inventory_data: Dict):
        try:
            await self.data_processor.add_inventory_data(inventory_data)
            logger.debug(f"Processed product: {inventory_data.get('product_id')}")
            
        except Exception as e:
            logger.error(f"Failed to process product {inventory_data.get('product_id')}: {e}")
    
    async def _run_data_merger(self):
        while self.running:
            try:
                merged_batch = await self.data_processor.get_merged_batch()
                
                if merged_batch:
                    success = await self.analytics_client.send_batch(merged_batch)
                    
                    if success:
                        logger.info(f"Sent batch of {len(merged_batch)} records to analytics")
                    else:
                        logger.error("Failed to send batch to analytics")
                
                await asyncio.sleep(5)
                
            except Exception as e:
                logger.error(f"Error in data merger: {e}")
                await asyncio.sleep(10)
    
    async def _run_health_server(self):
        from aiohttp import web
        
        async def health_handler(request):
            health_status = {
                'status': 'healthy' if self.running else 'stopping',
                'consumers': {
                    'customer': 'running' if self.running else 'stopped',
                    'inventory': 'running' if self.running else 'stopped'
                },
                'data_processor': await self.data_processor.get_stats()
            }
            return web.json_response(health_status)
        
        app = web.Application()
        app.router.add_get('/health', health_handler)
        
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, '0.0.0.0', 8081)
        await site.start()
        
        logger.info("Health server started on port 8081")
    
    def _signal_handler(self, signum, frame):
        logger.info(f"Received signal {signum}, shutting down...")
        self.running = False
    
    async def stop(self):
        self.running = False
        self.executor.shutdown(wait=True)
        logger.info("Consumer manager stopped")