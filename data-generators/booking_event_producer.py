"""
Booking Event Producer - Simulates real-time travel booking events
Sends data to AWS Kinesis Data Stream
"""

import json
import time
import random
import boto3
from datetime import datetime, timedelta
from faker import Faker
from typing import Dict, List
import os
from dataclasses import dataclass, asdict
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

fake = Faker()

# Configuration
AWS_REGION = os.getenv('AWS_REGION', 'us-east-1')
STREAM_NAME = os.getenv('KINESIS_STREAM_NAME', 'travel-insights-dev-booking-events')
EVENTS_PER_SECOND = int(os.getenv('EVENTS_PER_SECOND', '10'))


@dataclass
class BookingEvent:
    """Booking event data model"""
    booking_id: str
    customer_id: str
    booking_type: str  # flight, hotel, car_rental
    booking_status: str  # confirmed, pending, cancelled
    booking_date: str
    travel_date: str
    destination: str
    origin: str
    booking_amount: float
    currency: str
    payment_method: str
    customer_segment: str  # premium, standard, budget
    booking_channel: str  # web, mobile, agent
    timestamp: str
    metadata: Dict


class BookingEventProducer:
    """Produces simulated booking events to Kinesis"""
    
    # Static data for realistic generation
    BOOKING_TYPES = ['flight', 'hotel', 'car_rental']
    BOOKING_STATUSES = ['confirmed', 'pending', 'cancelled']
    BOOKING_CHANNELS = ['web', 'mobile', 'agent']
    CUSTOMER_SEGMENTS = ['premium', 'standard', 'budget']
    PAYMENT_METHODS = ['credit_card', 'debit_card', 'paypal', 'bank_transfer']
    CURRENCIES = ['USD', 'EUR', 'GBP', 'JPY', 'AUD']
    
    # Popular destinations
    DESTINATIONS = [
        'New York', 'London', 'Paris', 'Tokyo', 'Dubai',
        'Singapore', 'Los Angeles', 'Hong Kong', 'Barcelona', 'Amsterdam',
        'Rome', 'Sydney', 'Bangkok', 'Istanbul', 'Miami'
    ]
    
    ORIGINS = [
        'New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix',
        'Philadelphia', 'San Antonio', 'San Diego', 'Dallas', 'San Jose',
        'Austin', 'Jacksonville', 'Fort Worth', 'Columbus', 'Charlotte'
    ]
    
    def __init__(self):
        """Initialize Kinesis client"""
        self.kinesis_client = boto3.client('kinesis', region_name=AWS_REGION)
        logger.info(f"Initialized Kinesis producer for stream: {STREAM_NAME}")
    
    def generate_booking_event(self) -> BookingEvent:
        """Generate a random booking event"""
        booking_type = random.choice(self.BOOKING_TYPES)
        booking_status = random.choices(
            self.BOOKING_STATUSES,
            weights=[0.85, 0.10, 0.05]  # Most bookings are confirmed
        )[0]
        
        customer_segment = random.choices(
            self.CUSTOMER_SEGMENTS,
            weights=[0.20, 0.60, 0.20]  # Most are standard
        )[0]
        
        # Generate amounts based on booking type and segment
        base_amounts = {
            'flight': (200, 2000),
            'hotel': (100, 1000),
            'car_rental': (50, 500)
        }
        
        segment_multipliers = {
            'premium': 2.0,
            'standard': 1.0,
            'budget': 0.6
        }
        
        min_amt, max_amt = base_amounts[booking_type]
        multiplier = segment_multipliers[customer_segment]
        booking_amount = round(random.uniform(min_amt, max_amt) * multiplier, 2)
        
        booking_date = datetime.now()
        travel_date = booking_date + timedelta(days=random.randint(7, 90))
        
        event = BookingEvent(
            booking_id=f"BK{fake.uuid4()[:8].upper()}",
            customer_id=f"CUST{random.randint(10000, 99999)}",
            booking_type=booking_type,
            booking_status=booking_status,
            booking_date=booking_date.isoformat(),
            travel_date=travel_date.isoformat(),
            destination=random.choice(self.DESTINATIONS),
            origin=random.choice(self.ORIGINS),
            booking_amount=booking_amount,
            currency=random.choices(
                self.CURRENCIES,
                weights=[0.60, 0.15, 0.10, 0.08, 0.07]
            )[0],
            payment_method=random.choice(self.PAYMENT_METHODS),
            customer_segment=customer_segment,
            booking_channel=random.choices(
                self.BOOKING_CHANNELS,
                weights=[0.50, 0.40, 0.10]
            )[0],
            timestamp=datetime.now().isoformat(),
            metadata={
                'loyalty_member': random.choice([True, False]),
                'promo_code_used': random.choice([True, False]),
                'trip_type': random.choice(['one_way', 'round_trip', 'multi_city']),
                'passengers': random.randint(1, 4)
            }
        )
        
        return event
    
    def send_to_kinesis(self, event: BookingEvent) -> Dict:
        """Send event to Kinesis stream"""
        try:
            event_dict = asdict(event)
            response = self.kinesis_client.put_record(
                StreamName=STREAM_NAME,
                Data=json.dumps(event_dict),
                PartitionKey=event.customer_id
            )
            
            return {
                'success': True,
                'shard_id': response['ShardId'],
                'sequence_number': response['SequenceNumber']
            }
        except Exception as e:
            logger.error(f"Error sending to Kinesis: {e}")
            return {'success': False, 'error': str(e)}
    
    def produce_events(self, duration_seconds: int = None):
        """
        Continuously produce events
        
        Args:
            duration_seconds: How long to run (None = infinite)
        """
        logger.info(f"Starting event production at {EVENTS_PER_SECOND} events/sec")
        
        start_time = time.time()
        events_sent = 0
        errors = 0
        
        try:
            while True:
                # Check duration
                if duration_seconds and (time.time() - start_time) > duration_seconds:
                    break
                
                # Generate and send events
                for _ in range(EVENTS_PER_SECOND):
                    event = self.generate_booking_event()
                    result = self.send_to_kinesis(event)
                    
                    if result['success']:
                        events_sent += 1
                        if events_sent % 100 == 0:
                            logger.info(f"Sent {events_sent} events, {errors} errors")
                    else:
                        errors += 1
                        logger.error(f"Failed to send event: {result.get('error')}")
                
                # Sleep to maintain rate
                time.sleep(1)
                
        except KeyboardInterrupt:
            logger.info("Production stopped by user")
        finally:
            elapsed = time.time() - start_time
            logger.info(f"""
Production Summary:
- Duration: {elapsed:.2f} seconds
- Events sent: {events_sent}
- Errors: {errors}
- Rate: {events_sent / elapsed:.2f} events/sec
            """)


def main():
    """Main execution"""
    producer = BookingEventProducer()
    
    # Run for 1 hour by default (can be changed)
    duration = int(os.getenv('DURATION_SECONDS', '3600'))
    
    try:
        producer.produce_events(duration_seconds=duration)
    except Exception as e:
        logger.error(f"Producer failed: {e}")
        raise


if __name__ == "__main__":
    main()