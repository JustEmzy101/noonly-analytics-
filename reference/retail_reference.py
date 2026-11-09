"""Deterministic retail reference data for the producer and gold dimensions.

The producer and the gold seed job both read this module so that event
attributes (product category, customer segment, region, campaign, etc.) agree
with the dimension tables. It is intentionally dependency-free and small enough
to keep the demo self-contained.
"""

from datetime import date, timedelta

CATEGORIES = ("books", "electronics", "fashion", "home", "sports")

SUBCATEGORIES = {
    "books": ("fiction", "non_fiction", "children", "reference"),
    "electronics": ("audio", "computers", "mobile", "wearables"),
    "fashion": ("accessories", "footwear", "outerwear", "tops"),
    "home": ("decor", "furniture", "kitchen", "lighting"),
    "sports": ("cycling", "fitness", "outdoor", "team_sports"),
}

BRANDS = (
    "Acme",
    "Aurora",
    "BluePeak",
    "Cedar",
    "Evergreen",
    "Harbor",
    "Lumen",
    "Northstar",
    "Orbit",
    "Summit",
)

GEOGRAPHIES = (
    ("US", "west", "Seattle"),
    ("US", "west", "San Francisco"),
    ("US", "central", "Chicago"),
    ("US", "east", "New York"),
    ("CA", "ontario", "Toronto"),
    ("UK", "london", "London"),
    ("DE", "berlin", "Berlin"),
    ("FR", "ile_de_france", "Paris"),
    ("AU", "nsw", "Sydney"),
    ("JP", "kanto", "Tokyo"),
)

SEGMENTS = ("bronze", "silver", "gold", "platinum")

CHANNELS = (
    {"channel": "web", "device_type": "desktop", "description": "Web desktop"},
    {"channel": "web", "device_type": "mobile", "description": "Web mobile"},
    {"channel": "mobile_app", "device_type": "ios", "description": "iOS app"},
    {"channel": "mobile_app", "device_type": "android", "description": "Android app"},
    {"channel": "store", "device_type": "pos", "description": "Retail point of sale"},
    {"channel": "partner", "device_type": "api", "description": "Partner integration"},
)

PAYMENT_METHODS = (
    {"payment_method": "card", "description": "Credit or debit card"},
    {"payment_method": "paypal", "description": "PayPal"},
    {"payment_method": "apple_pay", "description": "Apple Pay"},
    {"payment_method": "bank_transfer", "description": "Bank transfer"},
)

RETURN_REASONS = (
    "damaged",
    "wrong_item",
    "not_as_described",
    "changed_mind",
    "late_delivery",
)


def _product_price(product_id: int) -> float:
    return round(9.99 + ((product_id * 37) % 490), 2)


PRODUCTS = []
for product_id in range(1, 251):
    category = CATEGORIES[(product_id - 1) % len(CATEGORIES)]
    subcategory = SUBCATEGORIES[category][(product_id - 1) % 4]
    brand = BRANDS[(product_id - 1) % len(BRANDS)]
    list_price = _product_price(product_id)
    PRODUCTS.append(
        {
            "product_id": product_id,
            "product_name": f"{brand} {category} {product_id}",
            "product_category": category,
            "subcategory": subcategory,
            "product_brand": brand,
            "supplier_id": 100 + (product_id % 40),
            "list_price": list_price,
            "cost": round(list_price * 0.58, 2),
            "launch_date": date(2020, 1, 1) + timedelta(days=(product_id * 13) % 1800),
            "is_active": product_id % 37 != 0,
        }
    )

CUSTOMERS = []
for customer_id in range(1000, 10000):
    index = customer_id - 1000
    country, region, city = GEOGRAPHIES[index % len(GEOGRAPHIES)]
    segment = SEGMENTS[index % len(SEGMENTS)]
    CUSTOMERS.append(
        {
            "customer_id": customer_id,
            "customer_segment": segment,
            "tier": segment,
            "country": country,
            "region": region,
            "city": city,
            "signup_date": date(2020, 1, 1) + timedelta(days=(index * 7) % 2000),
            "is_active": customer_id % 101 != 0,
            "currency": "USD",
        }
    )

CAMPAIGNS = []
for campaign_number in range(1, 11):
    channel = CHANNELS[(campaign_number - 1) % len(CHANNELS)]["channel"]
    start_date = date(2025, 1, 1) + timedelta(days=(campaign_number - 1) * 45)
    CAMPAIGNS.append(
        {
            "campaign_id": f"cmp-{campaign_number:03d}",
            "campaign_name": f"{channel.title()} growth {campaign_number}",
            "channel": channel,
            "start_date": start_date,
            "end_date": start_date + timedelta(days=60),
            "budget": round(5000.0 + campaign_number * 1250.0, 2),
            "is_active": campaign_number % 9 != 0,
            "promo_code": f"PROMO{campaign_number:02d}",
        }
    )

PRODUCT_BY_ID = {product["product_id"]: product for product in PRODUCTS}
CUSTOMER_BY_ID = {customer["customer_id"]: customer for customer in CUSTOMERS}
CAMPAIGN_BY_ID = {campaign["campaign_id"]: campaign for campaign in CAMPAIGNS}
