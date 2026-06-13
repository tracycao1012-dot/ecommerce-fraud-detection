import csv
import random
import time
import uuid
import os
from datetime import datetime, timedelta

# Configuration
OUTPUT_DIR = "data/input"
NUM_BATCHES = 10
EVENTS_PER_BATCH = 1000
SLEEP_TIME = 2  # seconds between batches

# Ensure output directory exists
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Generate some consistent user IDs and product IDs
users = [f"user_{i}" for i in range(1, 51)]
products = [f"prod_{i}" for i in range(1, 101)]

# A few users specifically designed to trigger the fraud alert
# (They will have >5 cart events in a session and no purchase events)
fraud_users = ["fraud_user_1", "fraud_user_2"]
fraud_sessions = {u: str(uuid.uuid4()) for u in fraud_users}
fraud_cart_counts = {u: 0 for u in fraud_users}

print(f"Starting data generation. Writing to {OUTPUT_DIR}...")
print(f"Fraud users to watch for: {fraud_users}")

current_time = datetime.now() - timedelta(minutes=60) # start an hour ago

for batch in range(NUM_BATCHES):
    filename = os.path.join(OUTPUT_DIR, f"batch_{batch:04d}.csv")
    
    with open(filename, 'w', newline='') as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(["event_time", "event_type", "product_id", "user_id", "user_session"])
        
        for _ in range(EVENTS_PER_BATCH):
            # Advance time slightly
            current_time += timedelta(seconds=random.randint(1, 5))
            event_time_str = current_time.strftime("%Y-%m-%d %H:%M:%S UTC")
            
            # Decide if this is a normal user or a fraud user
            if random.random() < 0.1 and sum(fraud_cart_counts.values()) < 15:
                # Fraud user logic: generate cart events, no purchases
                user = random.choice(fraud_users)
                event_type = "cart"
                session = fraud_sessions[user]
                fraud_cart_counts[user] += 1
            else:
                # Normal user logic: views, carts, and purchases
                user = random.choice(users)
                session = str(uuid.uuid4()) # In a real scenario sessions last longer, but this is fine for random normal traffic
                event_type = random.choices(["view", "cart", "purchase"], weights=[0.7, 0.2, 0.1])[0]
                
            product = random.choice(products)
            
            writer.writerow([event_time_str, event_type, product, user, session])
            
    print(f"Wrote {filename} with {EVENTS_PER_BATCH} events.")
    time.sleep(SLEEP_TIME)

print("Data generation complete.")
