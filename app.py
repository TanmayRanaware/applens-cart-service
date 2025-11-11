"""
Cart Service - Handles shopping cart management
Interacts with: User Service, Product Service, Inventory Service
Publishes to Kafka: cart.updated, cart.cleared
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import List, Optional
import httpx
import json
from kafka import KafkaProducer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Cart Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Service URLs
USER_SERVICE_URL = os.getenv("USER_SERVICE_URL", "http://localhost:8001")
PRODUCT_SERVICE_URL = os.getenv("PRODUCT_SERVICE_URL", "http://localhost:8002")
INVENTORY_SERVICE_URL = os.getenv("INVENTORY_SERVICE_URL", "http://localhost:8005")

# In-memory cart store
carts_db = {}


class CartItem(BaseModel):
    product_id: str
    quantity: int
    price: Optional[float] = None


class Cart(BaseModel):
    user_id: str
    items: List[CartItem]
    total_amount: float
    item_count: int


class CartItemAdd(BaseModel):
    product_id: str
    quantity: int


@app.get("/")
def health_check():
    return {"service": "cart-service", "status": "healthy"}


@app.get("/cart/{user_id}", response_model=Cart)
def get_cart(user_id: str):
    """Get user's cart"""
    # Validate user
    try:
        with httpx.Client() as client:
            user_response = client.post(f"{USER_SERVICE_URL}/users/{user_id}/validate")
            user_response.raise_for_status()
    except:
        raise HTTPException(status_code=404, detail="User not found")
    
    if user_id not in carts_db:
        carts_db[user_id] = {"user_id": user_id, "items": []}
    
    cart = carts_db[user_id]
    
    # Calculate totals
    total = 0.0
    item_count = 0
    
    for item in cart["items"]:
        # Get current product price
        try:
            with httpx.Client() as client:
                product_response = client.get(f"{PRODUCT_SERVICE_URL}/products/{item['product_id']}")
                if product_response.status_code == 200:
                    product = product_response.json()
                    item["price"] = product["price"]
                    total += product["price"] * item["quantity"]
                    item_count += item["quantity"]
        except:
            pass
    
    return {
        "user_id": user_id,
        "items": cart["items"],
        "total_amount": total,
        "item_count": item_count
    }


@app.post("/cart/{user_id}/items")
def add_to_cart(user_id: str, item: CartItemAdd):
    """Add item to cart"""
    # Validate user
    try:
        with httpx.Client() as client:
            user_response = client.post(f"{USER_SERVICE_URL}/users/{user_id}/validate")
            user_response.raise_for_status()
    except:
        raise HTTPException(status_code=404, detail="User not found")
    
    # Validate product and check availability
    try:
        with httpx.Client() as client:
            product_response = client.get(f"{PRODUCT_SERVICE_URL}/products/{item.product_id}")
            product_response.raise_for_status()
            product = product_response.json()
            
            # Check inventory
            availability_response = client.get(f"{PRODUCT_SERVICE_URL}/products/{item.product_id}/availability")
            if availability_response.status_code == 200:
                availability = availability_response.json()
                if not availability.get("available") or availability.get("quantity", 0) < item.quantity:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Insufficient inventory. Available: {availability.get('quantity', 0)}"
                    )
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            raise HTTPException(status_code=404, detail="Product not found")
        raise
    
    if user_id not in carts_db:
        carts_db[user_id] = {"user_id": user_id, "items": []}
    
    cart = carts_db[user_id]
    
    # Check if item already exists in cart
    existing_item = None
    for cart_item in cart["items"]:
        if cart_item["product_id"] == item.product_id:
            existing_item = cart_item
            break
    
    if existing_item:
        existing_item["quantity"] += item.quantity
    else:
        cart["items"].append({
            "product_id": item.product_id,
            "quantity": item.quantity,
            "price": product["price"]
        })
    
    # Publish cart updated event
    producer.send("cart-events", {
        "event_type": "cart.updated",
        "user_id": user_id,
        "product_id": item.product_id,
        "quantity": item.quantity
    })
    
    logger.info(f"Item added to cart: user {user_id}, product {item.product_id}")
    return {"status": "added", "cart": get_cart(user_id)}


@app.delete("/cart/{user_id}/items/{product_id}")
def remove_from_cart(user_id: str, product_id: str):
    """Remove item from cart"""
    if user_id not in carts_db:
        raise HTTPException(status_code=404, detail="Cart not found")
    
    cart = carts_db[user_id]
    cart["items"] = [item for item in cart["items"] if item["product_id"] != product_id]
    
    # Publish cart updated event
    producer.send("cart-events", {
        "event_type": "cart.updated",
        "user_id": user_id,
        "product_id": product_id,
        "action": "removed"
    })
    
    return {"status": "removed", "cart": get_cart(user_id)}


@app.put("/cart/{user_id}/items/{product_id}")
def update_cart_item(user_id: str, product_id: str, quantity: int):
    """Update item quantity in cart"""
    if user_id not in carts_db:
        raise HTTPException(status_code=404, detail="Cart not found")
    
    if quantity <= 0:
        return remove_from_cart(user_id, product_id)
    
    cart = carts_db[user_id]
    for item in cart["items"]:
        if item["product_id"] == product_id:
            # Check availability
            try:
                with httpx.Client() as client:
                    availability_response = client.get(f"{PRODUCT_SERVICE_URL}/products/{product_id}/availability")
                    if availability_response.status_code == 200:
                        availability = availability_response.json()
                        if availability.get("quantity", 0) < quantity:
                            raise HTTPException(
                                status_code=400,
                                detail=f"Insufficient inventory. Available: {availability.get('quantity', 0)}"
                            )
            except httpx.HTTPStatusError:
                pass
            
            item["quantity"] = quantity
            
            # Publish cart updated event
            producer.send("cart-events", {
                "event_type": "cart.updated",
                "user_id": user_id,
                "product_id": product_id,
                "quantity": quantity
            })
            
            return {"status": "updated", "cart": get_cart(user_id)}
    
    raise HTTPException(status_code=404, detail="Item not found in cart")


@app.delete("/cart/{user_id}")
def clear_cart(user_id: str):
    """Clear user's cart"""
    if user_id not in carts_db:
        raise HTTPException(status_code=404, detail="Cart not found")
    
    carts_db[user_id]["items"] = []
    
    # Publish cart cleared event
    producer.send("cart-events", {
        "event_type": "cart.cleared",
        "user_id": user_id
    })
    
    return {"status": "cleared"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8009)

