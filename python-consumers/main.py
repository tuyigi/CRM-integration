import asyncio
import sys
import logging

from consumer_manager import ConsumerManager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main():
    """Main entry point"""
    logger.info("Starting E-Commerce Integration Consumer")
    
    manager = ConsumerManager()
    
    try:
        await manager.start()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        return 1
    
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))