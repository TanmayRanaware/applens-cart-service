# Cart Service

Microservice for shopping cart management in the e-commerce platform.

## Features
- Add/remove items from cart
- Update item quantities
- Cart validation with inventory checks
- Integration with User, Product, and Inventory services
- Publishes cart events to Kafka (cart.updated, cart.cleared)

## Endpoints
- `GET /` - Health check
- `GET /cart/{user_id}` - Get user's cart
- `POST /cart/{user_id}/items` - Add item to cart
- `DELETE /cart/{user_id}/items/{product_id}` - Remove item from cart
- `PUT /cart/{user_id}/items/{product_id}` - Update item quantity
- `DELETE /cart/{user_id}` - Clear cart

## Environment Variables
- `KAFKA_BOOTSTRAP_SERVERS` - Kafka broker address (default: localhost:9092)
- `USER_SERVICE_URL` - User service URL (default: http://localhost:8001)
- `PRODUCT_SERVICE_URL` - Product service URL (default: http://localhost:8002)
- `INVENTORY_SERVICE_URL` - Inventory service URL (default: http://localhost:8005)

## Running
```bash
pip install -r requirements.txt
python app.py
```

Service runs on port 8009

