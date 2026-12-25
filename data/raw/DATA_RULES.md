# Data Rules & Challenge Specification

## Datasets
- `orders.csv`: `order_id, order_date, customer_id, product_id, quantity, unit_price, discount, channel, city` (Order-line facts; 100,000+ rows)
- `customers.csv`: `customer_id, customer_name, email, city, customer_segment, registration_date` (Customer master)
- `products.csv`: `product_id, product_name, category, brand, list_price, active_flag` (Product master)
- `payments.csv`: `payment_id, order_id, payment_date, payment_method, payment_amount, payment_status` (Payment records)
- `deliveries.csv`: `delivery_id, order_id, dispatch_date, delivery_date, delivery_status, courier_partner` (Delivery records)

## Data Rules
1. **Required Business Keys:** Required business keys (`order_id`, `customer_id`, `product_id`, `payment_id`, `delivery_id`) must be present and valid/matched; identify and quarantine or flag records with missing or invalid keys.
2. **Quantity & Unit Price:** `quantity` must be a positive integer (`> 0`) and `unit_price` must be greater than zero (`> 0`).
3. **Discount Bounds:** `discount` must be between `0` and the gross line amount (`0 <= discount <= quantity * unit_price`).
4. **Date & Timestamp Parsing:** Parse all date fields into valid date/timestamp types (`YYYY-MM-DD`); quarantine or nullify malformed values.
5. **Duplicate Detection:** Detect duplicate transaction rows using an explained business key (`order_id` or composite transaction key) rather than blindly dropping records; log/quarantine duplicates with clear auditability.
6. **Payment & Delivery Reconciliation:** Payment and delivery records may be missing or unmatched; preserve exceptions for reconciliation rather than silently losing orders.
7. **Net Sales Formula:** `net_sales = (quantity * unit_price) - discount`.
