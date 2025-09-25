#!/usr/bin/env python3
"""
SQS Queue Monitor - Polls the meshing queue and estimates completion time
"""

import boto3
import time
import json
import argparse
from datetime import datetime, timedelta
from collections import deque
from typing import Dict, Any, Optional
import statistics
import logging
from pathlib import Path
import json

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

def load_config() -> Dict[str, Any]:
        """Load configuration from config.json file"""
        config_path = Path(__file__).parent / 'config.json'
        
        if not config_path.exists():
            raise FileNotFoundError(f"Configuration file not found: {config_path}")
        
        try:
            with open(config_path, 'r') as f:
                config = json.load(f)
            return config
        except json.JSONDecodeError as e:
            raise ValueError(f"Invalid JSON in config file: {e}")

class QueueMonitor:
    """Monitor SQS queue consumption rate and estimate completion time"""
    
    def __init__(self, queue_url: str, region: str = 'eu-north-1', poll_interval: int = 60):
        """
        Initialize the queue monitor
        
        Args:
            queue_url: The SQS queue URL to monitor
            region: AWS region for the queue
            poll_interval: How often to poll the queue (seconds)
        """
        self.queue_url = queue_url
        self.region = region
        self.poll_interval = poll_interval
        
        # Initialize SQS client
        try:
            self.sqs = boto3.client('sqs', region_name=region)
            logger.info(f"Initialized SQS client for region: {region}")
        except Exception as e:
            logger.error(f"Failed to initialize SQS client: {e}")
            raise
        
        # Store historical data for rate calculation
        self.message_history = deque(maxlen=10)  # Keep last 10 measurements
        self.start_time = datetime.now()

    def get_queue_attributes(self) -> Dict[str, Any]:
        """Get current queue attributes"""
        try:
            response = self.sqs.get_queue_attributes(
                QueueUrl=self.queue_url,
                AttributeNames=[
                    'ApproximateNumberOfMessages',
                    'ApproximateNumberOfMessagesNotVisible',
                    'ApproximateNumberOfMessagesDelayed'
                ]
            )
            return response['Attributes']
        except Exception as e:
            logger.error(f"Failed to get queue attributes: {e}")
            return {}
    
    def calculate_consumption_rate(self) -> Optional[float]:
        """
        Calculate the current consumption rate (messages per minute)
        
        Returns:
            Consumption rate in messages per minute, or None if insufficient data
        """
        if len(self.message_history) < 2:
            return None
        
        # Calculate rate based on recent measurements
        rates = []
        for i in range(1, len(self.message_history)):
            prev_time, prev_count = self.message_history[i-1]
            curr_time, curr_count = self.message_history[i]
            
            time_diff = (curr_time - prev_time).total_seconds() / 60  # Convert to minutes
            if time_diff > 0:
                message_diff = prev_count - curr_count  # Messages consumed
                rate = message_diff / time_diff
                if rate >= 0:  # Only consider positive consumption rates
                    rates.append(rate)
        
        if not rates:
            return None
        
        # Return average rate
        return statistics.mean(rates)
    
    def estimate_completion_time(self, current_messages: int, consumption_rate: float) -> Optional[datetime]:
        """
        Estimate when the queue will be empty
        
        Args:
            current_messages: Current number of messages in queue
            consumption_rate: Messages consumed per minute
            
        Returns:
            Estimated completion time, or None if rate is 0
        """
        if consumption_rate <= 0:
            return None
        
        minutes_remaining = current_messages / consumption_rate
        return datetime.now() + timedelta(minutes=minutes_remaining)
    
    def format_time_remaining(self, completion_time: datetime) -> str:
        """Format the remaining time in a human-readable format"""
        remaining = completion_time - datetime.now()
        
        if remaining.total_seconds() < 0:
            return "Queue should be empty now"
        
        total_seconds = int(remaining.total_seconds())
        hours = total_seconds // 3600
        minutes = (total_seconds % 3600) // 60
        seconds = total_seconds % 60
        
        if hours > 0:
            return f"{hours}h {minutes}m {seconds}s"
        elif minutes > 0:
            return f"{minutes}m {seconds}s"
        else:
            return f"{seconds}s"
    
    def print_status(self, attributes: Dict[str, Any], consumption_rate: Optional[float], 
                    completion_time: Optional[datetime]):
        """Print current status to console"""
        current_messages = int(attributes.get('ApproximateNumberOfMessages', 0))
        invisible_messages = int(attributes.get('ApproximateNumberOfMessagesNotVisible', 0))
        delayed_messages = int(attributes.get('ApproximateNumberOfMessagesDelayed', 0))
        
        total_messages = current_messages + invisible_messages + delayed_messages
        
        print(f"\n{'='*60}")
        print(f"Queue Status at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"{'='*60}")
        print(f"Messages available:     {current_messages:,}")
        print(f"Messages in flight:     {invisible_messages:,}")
        print(f"Messages delayed:       {delayed_messages:,}")
        print(f"Total messages:         {total_messages:,}")
        
        if consumption_rate is not None:
            print(f"Consumption rate:       {consumption_rate:.2f} msg/min")
            
            if completion_time is not None:
                time_remaining = self.format_time_remaining(completion_time)
                print(f"Estimated completion:   {completion_time.strftime('%Y-%m-%d %H:%M:%S')}")
                print(f"Time remaining:         {time_remaining}")
            else:
                print("Estimated completion:   Unable to calculate (no consumption)")
        else:
            print("Consumption rate:       Calculating... (need more data)")
        
        # Show monitoring duration
        duration = datetime.now() - self.start_time
        print(f"Monitoring for:         {self.format_time_remaining(self.start_time + duration)}")
        print(f"{'='*60}")
    
    def run(self):
        """Main monitoring loop"""
        logger.info(f"Starting queue monitor for: {self.queue_url}")
        logger.info(f"Polling interval: {self.poll_interval} seconds")
        
        try:
            while True:
                # Get current queue status
                attributes = self.get_queue_attributes()
                
                if not attributes:
                    logger.warning("Failed to get queue attributes, retrying...")
                    time.sleep(self.poll_interval)
                    continue
                
                current_messages = int(attributes.get('ApproximateNumberOfMessages', 0))
                current_time = datetime.now()
                
                # Store measurement
                self.message_history.append((current_time, current_messages))
                
                # Calculate consumption rate and estimate completion
                consumption_rate = self.calculate_consumption_rate()
                completion_time = None
                
                if consumption_rate is not None and current_messages > 0:
                    completion_time = self.estimate_completion_time(current_messages, consumption_rate)
                
                # Print status
                self.print_status(attributes, consumption_rate, completion_time)
                
                # Wait for next poll
                time.sleep(self.poll_interval)
                
        except KeyboardInterrupt:
            logger.info("Monitoring stopped by user")
        except Exception as e:
            logger.error(f"Monitoring error: {e}")
            raise


def main():
    """Main entry point"""
    # Load configuration
    config = load_config()

    SQS_QUEUE_URL = config.get('SQS_QUEUE_URL')
    AWS_REGION = config.get('AWS_REGION', 'eu-north-1')
    DEFAULT_POLL_INTERVAL = config.get('DEFAULT_POLL_INTERVAL', 60)  # seconds

    parser = argparse.ArgumentParser(description='Monitor SQS queue consumption and estimate completion time')
    parser.add_argument(
        '--queue-url', 
        default=SQS_QUEUE_URL,
        help='SQS queue URL to monitor'
    )
    parser.add_argument(
        '--region', 
        default=AWS_REGION,
        help='AWS region for the queue'
    )
    parser.add_argument(
        '--interval', 
        type=int, 
        default=DEFAULT_POLL_INTERVAL,
        help=f'Polling interval in seconds (default: {DEFAULT_POLL_INTERVAL})'
    )
    parser.add_argument(
        '--once',
        action='store_true',
        help='Run once and exit (don\'t continuously monitor)'
    )
    
    args = parser.parse_args()

    if not args.queue_url:
        print("Error: --queue-url is required")
        return
    
    # Create and run monitor
    monitor = QueueMonitor(args.queue_url, args.region, args.interval)
    
    if args.once:
        # Single check mode
        attributes = monitor.get_queue_attributes()
        if attributes:
            current_messages = int(attributes.get('ApproximateNumberOfMessages', 0))
            monitor.message_history.append((datetime.now(), current_messages))
            monitor.print_status(attributes, None, None)
        else:
            print("Failed to get queue attributes")
    else:
        # Continuous monitoring mode
        monitor.run()


if __name__ == '__main__':
    main()
