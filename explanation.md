# Assignment Explanation

**Scenario:** C (E-Commerce Fraud Detection)

### Why chose this window type?
For analyzing e-commerce behavior, a **Session Window** is the most appropriate choice because user activity naturally clusters into discrete "shopping trips" or sessions. 

Unlike fixed-interval windows (like Tumbling or Sliding windows) which evaluate data at rigid time boundaries, session windows are dynamic and data-driven. A user might browse, add items, and checkout in a 15-minute burst, then leave the site. If we used a tumbling window that happened to reset in the middle of their shopping spree, a single logical shopping trip would be split into two separate windows, potentially skewing our analysis (e.g., missing the cart-without-purchase pattern because the cart events fell in window 1, and the absence of a purchase was evaluated in window 2). 

A session window with a 30-minute gap duration groups all events for a specific user together as long as those events occur within 30 minutes of each other. This perfectly captures the entirety of their continuous engagement, allowing us to accurately identify bot-like behavior during that specific interaction.

### Where does the pipeline require state?
The pipeline inherently requires state because it performs **stateful aggregations** over time. Specifically, state is maintained in the following areas:

1. **Session Window Management:** Spark Structured Streaming must remember the `start` and `end` times of the current session for each `user_id`. When a new event arrives for a user, Spark checks its state to see if the event falls within the 30-minute gap of their active session. If it does, the session window is expanded.
2. **Aggregations:** We are calculating `cart_count` and `purchase_count`. Spark must keep these running totals in its state store for each active user session. 
3. **Watermarking (`withWatermark`):** Because state takes up memory, we use a watermark. Spark tracks the maximum event time seen so far minus the watermark threshold (10 minutes) and the session gap (30 minutes). State is required to hold onto these intermediate session aggregates until the watermark advances past the session boundary, indicating that no more late data can arrive for that session. Once the watermark passes, Spark evaluates our filter (`cart_count > 5` and `purchase_count == 0`), triggers the alert if necessary, and finally evicts the session from the state store to free up memory.
