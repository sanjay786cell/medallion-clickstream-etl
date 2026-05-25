#!/usr/bin/env python3
"""E-Commerce Clickstream Data Generator

Generates realistic user session clickstream events in JSON format.
Can generate historical data or real-time event streams.
"""

import os
import sys
import json
import uuid
import random
import argparse
from datetime import datetime, timedelta

# Product categories and items with realistic prices
PRODUCT_CATALOG = {
    "Electronics": [
        {"product_id": "P_ELEC_01", "name": "Wireless Noise-Cancelling Headphones", "price": 199.99},
        {"product_id": "P_ELEC_02", "name": "Mechanical Gaming Keyboard", "price": 89.99},
        {"product_id": "P_ELEC_03", "name": "Smart Watch Series 5", "price": 299.99},
        {"product_id": "P_ELEC_04", "name": "Portable Bluetooth Speaker", "price": 49.99},
        {"product_id": "P_ELEC_05", "name": "4K Ultra HD Webcam", "price": 79.99}
    ],
    "Apparel": [
        {"product_id": "P_APP_01", "name": "Organic Cotton Hoodie", "price": 59.99},
        {"product_id": "P_APP_02", "name": "Classic Denim Jacket", "price": 79.99},
        {"product_id": "P_APP_03", "name": "Running Athletic Shoes", "price": 110.00},
        {"product_id": "P_APP_04", "name": "Minimalist Leather Belt", "price": 35.00},
        {"product_id": "P_APP_05", "name": "Comfort Fit Chinos", "price": 45.00}
    ],
    "Home & Kitchen": [
        {"product_id": "P_HOME_01", "name": "Premium Drip Coffee Maker", "price": 129.99},
        {"product_id": "P_HOME_02", "name": "Stainless Steel Cookware Set", "price": 249.99},
        {"product_id": "P_HOME_03", "name": "Ergonomic Office Desk Chair", "price": 189.99},
        {"product_id": "P_HOME_04", "name": "Smart LED Table Lamp", "price": 39.99},
        {"product_id": "P_HOME_05", "name": "Vacuum Insulated Water Bottle", "price": 24.99}
    ],
    "Books": [
        {"product_id": "P_BOOK_01", "name": "Data Engineering CookBook", "price": 44.99},
        {"product_id": "P_BOOK_02", "name": "Designing Data-Intensive Applications", "price": 49.99},
        {"product_id": "P_BOOK_03", "name": "Python for Data Analysis", "price": 39.99},
        {"product_id": "P_BOOK_04", "name": "Introduction to Algorithms", "price": 89.99},
        {"product_id": "P_BOOK_05", "name": "Learning Spark 2nd Ed", "price": 42.50}
    ]
}

# IP Address Pool representing different regions
GEOGRAPHIES = [
    {"ip": "192.168.1.1", "country": "United States", "region": "California"},  # Fallback range local
    {"ip": "54.240.161.", "country": "United States", "region": "Virginia"},
    {"ip": "46.51.192.", "country": "Ireland", "region": "Leinster"},
    {"ip": "52.95.120.", "country": "Germany", "region": "Hesse"},
    {"ip": "175.41.29.", "country": "Japan", "region": "Tokyo"},
    {"ip": "150.101.0.", "country": "Australia", "region": "New South Wales"},
    {"ip": "200.221.2.", "country": "Brazil", "region": "Sao Paulo"},
    {"ip": "103.86.176.", "country": "India", "region": "Maharashtra"},
    {"ip": "196.25.255.", "country": "South Africa", "region": "Gauteng"},
    {"ip": "24.48.0.", "country": "Canada", "region": "Quebec"}
]

# Browser/OS pairs (User Agents)
USER_AGENTS = [
    {"ua": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36", "device": "Desktop"},
    {"ua": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3 Safari/605.1.15", "device": "Desktop"},
    {"ua": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_3_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3.1 Mobile/15E148 Safari/604.1", "device": "Mobile"},
    {"ua": "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Mobile Safari/537.36", "device": "Mobile"},
    {"ua": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0", "device": "Desktop"},
    {"ua": "Mozilla/5.0 (iPad; CPU OS 17_3 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) FxiOS/123.0 Mobile/15E148 Safari/605.1.15", "device": "Tablet"}
]

def generate_session(user_id: str, start_time: datetime) -> list:
    """Generate a series of realistic sequential events representing a user session."""
    session_id = str(uuid.uuid4())
    geo = random.choice(GEOGRAPHIES)
    ip_address = geo["ip"] + str(random.randint(1, 254))
    ua_data = random.choice(USER_AGENTS)
    
    events = []
    current_time = start_time
    
    # All sessions start with page_view
    events.append({
        "event_id": str(uuid.uuid4()),
        "user_id": user_id,
        "session_id": session_id,
        "event_type": "page_view",
        "product_id": None,
        "category": None,
        "price": None,
        "timestamp": current_time.isoformat(),
        "ip_address": ip_address,
        "user_agent": ua_data["ua"],
        "device": ua_data["device"]
    })
    
    # 85% chance user looks at a product
    if random.random() < 0.85:
        current_time += timedelta(seconds=random.randint(10, 180))
        category = random.choice(list(PRODUCT_CATALOG.keys()))
        product = random.choice(PRODUCT_CATALOG[category])
        
        events.append({
            "event_id": str(uuid.uuid4()),
            "user_id": user_id,
            "session_id": session_id,
            "event_type": "product_view",
            "product_id": product["product_id"],
            "category": category,
            "price": product["price"],
            "timestamp": current_time.isoformat(),
            "ip_address": ip_address,
            "user_agent": ua_data["ua"],
            "device": ua_data["device"]
        })
        
        # 45% chance user adds it to cart
        if random.random() < 0.45:
            current_time += timedelta(seconds=random.randint(10, 60))
            events.append({
                "event_id": str(uuid.uuid4()),
                "user_id": user_id,
                "session_id": session_id,
                "event_type": "add_to_cart",
                "product_id": product["product_id"],
                "category": category,
                "price": product["price"],
                "timestamp": current_time.isoformat(),
                "ip_address": ip_address,
                "user_agent": ua_data["ua"],
                "device": ua_data["device"]
            })
            
            # 55% chance user proceeds to purchase
            if random.random() < 0.55:
                current_time += timedelta(seconds=random.randint(30, 300))
                events.append({
                    "event_id": str(uuid.uuid4()),
                    "user_id": user_id,
                    "session_id": session_id,
                    "event_type": "purchase",
                    "product_id": product["product_id"],
                    "category": category,
                    "price": product["price"],
                    "timestamp": current_time.isoformat(),
                    "ip_address": ip_address,
                    "user_agent": ua_data["ua"],
                    "device": ua_data["device"]
                })
                
    # Introduce occasional anomalies to test Data Quality validations (5% chance)
    if random.random() < 0.05 and events:
        bad_event = events[-1]
        anomaly_type = random.choice(["null_user", "negative_price", "duplicate"])
        if anomaly_type == "null_user":
            bad_event["user_id"] = None
        elif anomaly_type == "negative_price" and bad_event["price"] is not None:
            bad_event["price"] = -100.00
        elif anomaly_type == "duplicate":
            # Add exact duplicate event
            events.append(bad_event.copy())
            
    return events

def main():
    parser = argparse.ArgumentParser(description="Generate clickstream event datasets.")
    parser.add_argument("--days", type=int, default=1, help="Number of days of data to generate")
    parser.add_argument("--sessions", type=int, default=100, help="Number of sessions per day")
    parser.add_argument("--output-dir", type=str, default="data/raw", help="Output directory")
    parser.add_argument("--date", type=str, default=None, help="Specific target date YYYY-MM-DD to generate data for. If provided, --days is ignored.")
    args = parser.parse_args()
    
    os.makedirs(args.output_dir, exist_ok=True)
    
    # Generate user pool
    users = [f"USR_{i:04d}" for i in range(1, 201)]
    
    total_events = 0
    
    if args.date:
        # Generate exactly 1 day of data for the specific target date
        try:
            target_date = datetime.strptime(args.date, "%Y-%m-%d")
        except ValueError:
            print(f"Error: Invalid date format for '{args.date}'. Expected YYYY-MM-DD.")
            sys.exit(1)
            
        print(f"Generating data specifically for date {args.date} in '{args.output_dir}'...")
        day_events = []
        for _ in range(args.sessions):
            user = random.choice(users)
            # Stagger sessions throughout the 24 hours
            session_hour = random.randint(0, 23)
            session_minute = random.randint(0, 59)
            session_start = target_date.replace(hour=session_hour, minute=session_minute, second=0, microsecond=0)
            
            day_events.extend(generate_session(user, session_start))
            
        # Shuffle events so they aren't perfectly in chronological session order
        random.shuffle(day_events)
        
        # Write to daily JSON file
        file_path = os.path.join(args.output_dir, f"clickstream_{args.date}.json")
        with open(file_path, "w") as f:
            for event in day_events:
                f.write(json.dumps(event) + "\n")
                
        total_events = len(day_events)
        print(f"  - Generated {total_events} events for {args.date} -> {file_path}")
    else:
        # Original logic: Generate X past days based on current system time
        base_date = datetime.now() - timedelta(days=args.days)
        print(f"Generating data for {args.days} days in '{args.output_dir}'...")
        
        for day in range(args.days):
            target_date = base_date + timedelta(days=day)
            date_str = target_date.strftime("%Y-%m-%d")
            
            day_events = []
            for _ in range(args.sessions):
                user = random.choice(users)
                session_hour = random.randint(0, 23)
                session_minute = random.randint(0, 59)
                session_start = target_date.replace(hour=session_hour, minute=session_minute, second=0, microsecond=0)
                
                day_events.extend(generate_session(user, session_start))
                
            # Shuffle events so they aren't perfectly in chronological session order
            random.shuffle(day_events)
            
            # Write to daily JSON file
            file_path = os.path.join(args.output_dir, f"clickstream_{date_str}.json")
            with open(file_path, "w") as f:
                for event in day_events:
                    f.write(json.dumps(event) + "\n")
                    
            total_events += len(day_events)
            print(f"  - Generated {len(day_events)} events for {date_str} -> {file_path}")
            
    print(f"Successfully generated a total of {total_events} events.")

if __name__ == "__main__":
    main()
