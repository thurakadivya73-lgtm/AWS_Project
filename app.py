"""
StyleLane Inventory Management Cloud Application
Single-file Flask backend supporting Amazon DynamoDB, Amazon SNS,
IAM Instance Profile authentication via Boto3's default credential chain,
and a persistent Local Demo Mode backed by instance/demo_data.json.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import secrets
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from flask import (
    Flask,
    Response,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


# ---------------------------------------------------------------------------
# Logging & Configuration (Non-secret environment variables only)
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("stylelane")

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
DEMO_DATA_PATH = INSTANCE_DIR / "demo_data.json"

AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
TABLE_USERS = os.getenv("TABLE_USERS", "stylelane_users")
TABLE_INVENTORY = os.getenv("TABLE_INVENTORY", "stylelane_inventory")
TABLE_SHIPMENTS = os.getenv("TABLE_SHIPMENTS", "stylelane_shipments")
TABLE_ALERTS = os.getenv("TABLE_ALERTS", "stylelane_alerts")
TABLE_ORDERS = os.getenv("TABLE_ORDERS", "stylelane_orders")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()
REQUESTED_APP_MODE = os.getenv("APP_MODE", "auto").strip().lower()  # auto | local | aws
ALLOW_DEMO_SWITCH = os.getenv("ALLOW_DEMO_SWITCH", "true").strip().lower() == "true"

ALLOWED_ROLES = {"customer", "manager", "vendor", "admin"}
SHIPMENT_STATUSES = ["Requested", "Approved", "Dispatched", "In Transit", "Delivered", "Cancelled"]
CATEGORIES = ["Women", "Men", "Outerwear", "Knitwear", "Footwear", "Accessories", "Kids"]

ZARA_US_STORES = [
    {
        "store_id": "STR-NYC-SOHO",
        "store_name": "Zara SoHo Flagship",
        "city": "New York",
        "state": "NY",
        "address": "503 Broadway, New York, NY 10012",
        "region_zone": "Northeast",
    },
    {
        "store_id": "STR-NYC-5AVE",
        "store_name": "Zara Fifth Avenue",
        "city": "New York",
        "state": "NY",
        "address": "666 Fifth Ave, New York, NY 10103",
        "region_zone": "Northeast",
    },
    {
        "store_id": "STR-LAX-BEVH",
        "store_name": "Zara Beverly Hills",
        "city": "Los Angeles",
        "state": "CA",
        "address": "414 N Rodeo Dr, Beverly Hills, CA 90210",
        "region_zone": "West Coast",
    },
    {
        "store_id": "STR-CHI-MAGM",
        "store_name": "Zara Magnificent Mile",
        "city": "Chicago",
        "state": "IL",
        "address": "700 N Michigan Ave, Chicago, IL 60611",
        "region_zone": "Midwest",
    },
    {
        "store_id": "STR-MIA-LINC",
        "store_name": "Zara Lincoln Road",
        "city": "Miami",
        "state": "FL",
        "address": "420 Lincoln Rd, Miami Beach, FL 33139",
        "region_zone": "Southeast",
    },
    {
        "store_id": "STR-SFO-UNSQ",
        "store_name": "Zara Union Square",
        "city": "San Francisco",
        "state": "CA",
        "address": "250 Post St, San Francisco, CA 94108",
        "region_zone": "West Coast",
    },
]
STORE_MAP = {s["store_id"]: s for s in ZARA_US_STORES}

ROLE_HOME = {
    "customer": "/customer",
    "manager": "/manager",
    "vendor": "/vendor",
    "admin": "/admin",
}

app = Flask(__name__)
app.secret_key = os.getenv("FLASK_SECRET_KEY") or secrets.token_hex(32)
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    JSON_SORT_KEYS=False,
)


# ---------------------------------------------------------------------------
# Helpers: Time, Serialization, Formatting
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def future_date_iso(days: int) -> str:
    return (datetime.now(timezone.utc) + timedelta(days=days)).strftime("%Y-%m-%d")


def past_iso(hours: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(hours=hours)).replace(microsecond=0).isoformat()


def to_decimal(val: Any) -> Decimal:
    return Decimal(str(round(float(val), 2)))


def from_dynamo(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values into int/float for JSON."""
    if isinstance(obj, list):
        return [from_dynamo(i) for i in obj]
    if isinstance(obj, dict):
        return {k: from_dynamo(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def to_dynamo(obj: Any) -> Any:
    """Recursively convert floats into Decimal for Boto3 DynamoDB resource."""
    if isinstance(obj, list):
        return [to_dynamo(i) for i in obj]
    if isinstance(obj, dict):
        return {k: to_dynamo(v) for k, v in obj.items()}
    if isinstance(obj, float):
        return Decimal(str(round(obj, 2)))
    return obj


def compute_stock_status(quantity: int, reorder_threshold: int) -> str:
    if quantity <= 0:
        return "out"
    if quantity <= reorder_threshold:
        return "low"
    return "healthy"


def public_user(user: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in user.items() if k != "password_hash"}


def category_image(category: str) -> str:
    mapping = {
        "Women": "/static/images/cat-women.jpg",
        "Knitwear": "/static/images/cat-women.jpg",
        "Men": "/static/images/cat-men.jpg",
        "Outerwear": "/static/images/cat-men.jpg",
        "Footwear": "/static/images/cat-accessories.jpg",
        "Accessories": "/static/images/cat-accessories.jpg",
        "Kids": "/static/images/cat-women.jpg",
    }
    return mapping.get(category, "/static/images/cat-women.jpg")


# ---------------------------------------------------------------------------
# Seed Dataset Generator (Zara US Multi-Store Retail Inventory)
# ---------------------------------------------------------------------------
def build_seed_data() -> Dict[str, Any]:
    """Generate realistic Zara US inventory, users, shipments, orders, and alerts."""
    users = [
        {
            "user_id": "USR-ADMIN-01",
            "email": "admin@stylelane.io",
            "name": "Hannah Sterling",
            "password_hash": generate_password_hash("Admin@123"),
            "role": "admin",
            "store_id": None,
            "company": "StyleLane Cloud Ops",
            "status": "active",
            "created_at": past_iso(720),
        },
        {
            "user_id": "USR-MGR-SOHO",
            "email": "manager.soho@stylelane.io",
            "name": "Maya Lin",
            "password_hash": generate_password_hash("Manager@123"),
            "role": "manager",
            "store_id": "STR-NYC-SOHO",
            "company": "Zara SoHo Flagship",
            "status": "active",
            "created_at": past_iso(650),
        },
        {
            "user_id": "USR-MGR-LAX",
            "email": "manager.bevh@stylelane.io",
            "name": "Elena Rostova",
            "password_hash": generate_password_hash("Manager@123"),
            "role": "manager",
            "store_id": "STR-LAX-BEVH",
            "company": "Zara Beverly Hills",
            "status": "active",
            "created_at": past_iso(600),
        },
        {
            "user_id": "USR-MGR-CHI",
            "email": "manager.chi@stylelane.io",
            "name": "Marcus Bennett",
            "password_hash": generate_password_hash("Manager@123"),
            "role": "manager",
            "store_id": "STR-CHI-MAGM",
            "company": "Zara Magnificent Mile",
            "status": "active",
            "created_at": past_iso(580),
        },
        {
            "user_id": "USR-VND-01",
            "email": "vendor.inditex@stylelane.io",
            "name": "Diego Alvarez",
            "password_hash": generate_password_hash("Vendor@123"),
            "role": "vendor",
            "store_id": None,
            "company": "Inditex Textile Supply US",
            "status": "active",
            "created_at": past_iso(520),
        },
        {
            "user_id": "USR-VND-02",
            "email": "vendor.atelier@stylelane.io",
            "name": "Claire Moreau",
            "password_hash": generate_password_hash("Vendor@123"),
            "role": "vendor",
            "store_id": None,
            "company": "Atelier Footwear & Leather Co.",
            "status": "active",
            "created_at": past_iso(490),
        },
        {
            "user_id": "USR-CUST-01",
            "email": "olivia.hayes@example.com",
            "name": "Olivia Hayes",
            "password_hash": generate_password_hash("Customer@123"),
            "role": "customer",
            "store_id": "STR-NYC-SOHO",
            "company": None,
            "status": "active",
            "created_at": past_iso(300),
        },
        {
            "user_id": "USR-CUST-02",
            "email": "noah.carter@example.com",
            "name": "Noah Carter",
            "password_hash": generate_password_hash("Customer@123"),
            "role": "customer",
            "store_id": "STR-LAX-BEVH",
            "company": None,
            "status": "active",
            "created_at": past_iso(240),
        },
    ]

    catalog_templates = [
        # (sku, product_name, category, sub_category, size_range, color, season, price, vendor_id, vendor_name, desc)
        ("ZARA-WMN-0101", "Tailored Double-Breasted Blazer", "Women", "Blazers", "XS–XL", "Warm Sand", "FW26", 129.00, "USR-VND-01", "Inditex Textile Supply US", "Structured Italian wool-blend blazer with peak lapels and horn buttons."),
        ("ZARA-OUT-0104", "Belted Wool-Blend Trench Coat", "Outerwear", "Coats", "XS–L", "Camel", "FW26", 199.00, "USR-VND-01", "Inditex Textile Supply US", "Longline double-breasted trench with tonal tie belt and storm flap."),
        ("ZARA-WMN-0112", "High-Waist Wide-Leg Trousers", "Women", "Trousers", "XS–XL", "Ecru", "SS26", 69.90, "USR-VND-01", "Inditex Textile Supply US", "Fluid drape tailored trousers with front pleats and side pockets."),
        ("ZARA-KNT-0118", "Cashmere-Blend Crewneck Sweater", "Knitwear", "Sweaters", "XS–XL", "Ivory", "FW26", 109.00, "USR-VND-01", "Inditex Textile Supply US", "Soft brushed knit pullover with ribbed neckline and cuffs."),
        ("ZARA-OUT-0123", "Cropped Faux Leather Biker Jacket", "Outerwear", "Jackets", "XS–L", "Obsidian", "FW26", 119.00, "USR-VND-02", "Atelier Footwear & Leather Co.", "Boxy silhouette biker jacket with brushed silver zip hardware."),
        ("ZARA-WMN-0129", "Ribbed Knit Midi Dress", "Women", "Dresses", "XS–L", "Espresso", "FW26", 79.90, "USR-VND-01", "Inditex Textile Supply US", "Column silhouette ribbed knit dress with mock neck and subtle vent."),
        ("ZARA-MEN-0201", "Structured Wool Overcoat", "Men", "Coats", "S–XXL", "Charcoal", "FW26", 229.00, "USR-VND-01", "Inditex Textile Supply US", "Sharp single-breasted overcoat tailored in brushed virgin wool blend."),
        ("ZARA-MEN-0208", "Oversized Cotton Poplin Shirt", "Men", "Shirts", "S–XL", "Crisp White", "SS26", 49.90, "USR-VND-01", "Inditex Textile Supply US", "Compact organic cotton poplin button-down with dropped shoulder."),
        ("ZARA-MEN-0215", "Merino Turtleneck Pullover", "Men", "Knitwear", "S–XL", "Slate Grey", "FW26", 89.90, "USR-VND-01", "Inditex Textile Supply US", "Fine-gauge extra-soft merino turtleneck designed for layering."),
        ("ZARA-MEN-0222", "Selvedge Relaxed Straight Denim", "Men", "Denim", "28–36", "Washed Indigo", "CORE", 79.90, "USR-VND-01", "Inditex Textile Supply US", "13oz rigid cotton denim with contrast stitching and straight leg."),
        ("ZARA-FTW-0301", "Leather Chelsea Ankle Boots", "Footwear", "Boots", "US 6–12", "Black", "FW26", 149.00, "USR-VND-02", "Atelier Footwear & Leather Co.", "Smooth calfskin ankle boot featuring elastic gussets and stacked sole."),
        ("ZARA-FTW-0307", "Brushed Suede Penny Loafers", "Footwear", "Loafers", "US 6–12", "Tobacco", "CORE", 119.00, "USR-VND-02", "Atelier Footwear & Leather Co.", "Hand-finished suede loafer with cushioned insole and leather welt."),
        ("ZARA-ACC-0401", "Minimalist Structured Tote Bag", "Accessories", "Bags", "One Size", "Noir", "CORE", 139.00, "USR-VND-02", "Atelier Footwear & Leather Co.", "Architectural grained leather tote with magnetic clasp and laptop sleeve."),
        ("ZARA-ACC-0409", "Tortoiseshell Acetate Sunglasses", "Accessories", "Eyewear", "One Size", "Havana", "SS26", 45.90, "USR-VND-02", "Atelier Footwear & Leather Co.", "Sculpted square frame acetate sunglasses with UV400 tinted lenses."),
        ("ZARA-KNT-0142", "Cable Knit Cardigan Coat", "Knitwear", "Cardigans", "XS–L", "Oatmeal", "FW26", 99.90, "USR-VND-01", "Inditex Textile Supply US", "Chunky fisherman-rib open cardigan with patch front pockets."),
        ("ZARA-KID-0501", "Quilted Water-Repellent Parka", "Kids", "Outerwear", "4Y–14Y", "Stone Olive", "FW26", 69.90, "USR-VND-01", "Inditex Textile Supply US", "Thermal-lined quilted parka with detachable hood and storm cuffs."),
    ]

    # Store-specific (sku_index, quantity, reorder_threshold, hours_ago_restocked)
    store_allocations = {
        "STR-NYC-SOHO": [
            (0, 14, 15, 110),  # low
            (1, 0, 10, 260),   # out of stock!
            (2, 42, 12, 36),
            (3, 9, 12, 140),   # low
            (4, 28, 10, 48),
            (5, 31, 10, 72),
            (6, 18, 10, 60),
            (10, 6, 10, 190),  # low
            (12, 24, 8, 24),
            (13, 38, 15, 55),
        ],
        "STR-NYC-5AVE": [
            (0, 34, 15, 22),
            (1, 21, 10, 30),
            (6, 5, 12, 200),   # low
            (7, 56, 20, 18),
            (8, 27, 10, 44),
            (9, 19, 12, 85),
            (11, 22, 8, 66),
            (12, 7, 10, 150),  # low
        ],
        "STR-LAX-BEVH": [
            (0, 29, 12, 28),
            (2, 36, 12, 40),
            (4, 4, 10, 210),   # low
            (5, 25, 10, 62),
            (7, 48, 15, 20),
            (10, 19, 10, 50),
            (12, 30, 8, 14),
            (13, 8, 15, 165),  # low
        ],
        "STR-CHI-MAGM": [
            (1, 16, 12, 70),
            (3, 0, 10, 280),   # out of stock!
            (6, 24, 10, 35),
            (8, 11, 12, 125),  # low
            (9, 33, 12, 52),
            (10, 17, 10, 42),
            (14, 21, 10, 38),
            (15, 28, 12, 64),
        ],
        "STR-MIA-LINC": [
            (2, 46, 15, 16),
            (5, 23, 10, 50),
            (7, 41, 15, 32),
            (11, 6, 10, 180),  # low
            (13, 52, 15, 12),
            (15, 18, 10, 80),
        ],
        "STR-SFO-UNSQ": [
            (0, 22, 12, 44),
            (3, 26, 10, 58),
            (6, 15, 10, 76),
            (9, 29, 12, 40),
            (11, 14, 8, 90),
            (14, 5, 10, 175),  # low
        ],
    }

    inventory: List[Dict[str, Any]] = []
    for store_id, allocs in store_allocations.items():
        store = STORE_MAP[store_id]
        for idx, qty, threshold, hrs in allocs:
            sku, name, cat, sub_cat, sizes, color, season, price, v_id, v_name, desc = catalog_templates[idx]
            inventory.append(
                {
                    "store_id": store_id,
                    "sku": sku,
                    "product_name": name,
                    "category": cat,
                    "sub_category": sub_cat,
                    "size_range": sizes,
                    "color": color,
                    "season": season,
                    "store_name": store["store_name"],
                    "city": store["city"],
                    "state": store["state"],
                    "quantity": qty,
                    "reorder_threshold": threshold,
                    "unit_price": price,
                    "vendor_id": v_id,
                    "vendor_name": v_name,
                    "image_url": category_image(cat),
                    "description": desc,
                    "last_restocked_at": past_iso(hrs),
                    "updated_at": past_iso(max(2, hrs // 3)),
                }
            )

    shipments = [
        {
            "store_id": "STR-NYC-SOHO",
            "shipment_id": "SHP-2026-1001",
            "sku": "ZARA-OUT-0104",
            "product_name": "Belted Wool-Blend Trench Coat",
            "store_name": "Zara SoHo Flagship",
            "vendor_id": "USR-VND-01",
            "vendor_name": "Inditex Textile Supply US",
            "quantity": 35,
            "status": "In Transit",
            "tracking_number": "1Z999AA10123456784",
            "carrier": "UPS Priority Retail",
            "expected_date": future_date_iso(2),
            "requested_by": "Maya Lin",
            "notes": "Priority restock — flagship rack depleted during weekend promo.",
            "created_at": past_iso(38),
            "updated_at": past_iso(6),
        },
        {
            "store_id": "STR-NYC-SOHO",
            "shipment_id": "SHP-2026-1002",
            "sku": "ZARA-FTW-0301",
            "product_name": "Leather Chelsea Ankle Boots",
            "store_name": "Zara SoHo Flagship",
            "vendor_id": "USR-VND-02",
            "vendor_name": "Atelier Footwear & Leather Co.",
            "quantity": 25,
            "status": "Dispatched",
            "tracking_number": "FDX-8841209341",
            "carrier": "FedEx Ground Express",
            "expected_date": future_date_iso(3),
            "requested_by": "Maya Lin",
            "notes": "Full size run replenishment (US 6–12).",
            "created_at": past_iso(26),
            "updated_at": past_iso(10),
        },
        {
            "store_id": "STR-CHI-MAGM",
            "shipment_id": "SHP-2026-1003",
            "sku": "ZARA-KNT-0118",
            "product_name": "Cashmere-Blend Crewneck Sweater",
            "store_name": "Zara Magnificent Mile",
            "vendor_id": "USR-VND-01",
            "vendor_name": "Inditex Textile Supply US",
            "quantity": 40,
            "status": "Requested",
            "tracking_number": "",
            "carrier": "Pending Assignment",
            "expected_date": future_date_iso(5),
            "requested_by": "Marcus Bennett",
            "notes": "Out-of-stock cold weather surge — expedite approval.",
            "created_at": past_iso(12),
            "updated_at": past_iso(12),
        },
        {
            "store_id": "STR-LAX-BEVH",
            "shipment_id": "SHP-2026-1004",
            "sku": "ZARA-OUT-0123",
            "product_name": "Cropped Faux Leather Biker Jacket",
            "store_name": "Zara Beverly Hills",
            "vendor_id": "USR-VND-02",
            "vendor_name": "Atelier Footwear & Leather Co.",
            "quantity": 20,
            "status": "Approved",
            "tracking_number": "DHL-450019283",
            "carrier": "DHL Supply Chain",
            "expected_date": future_date_iso(4),
            "requested_by": "Elena Rostova",
            "notes": "Preparing dispatch crate from Los Angeles hub.",
            "created_at": past_iso(20),
            "updated_at": past_iso(8),
        },
        {
            "store_id": "STR-MIA-LINC",
            "shipment_id": "SHP-2026-1005",
            "sku": "ZARA-FTW-0307",
            "product_name": "Brushed Suede Penny Loafers",
            "store_name": "Zara Lincoln Road",
            "vendor_id": "USR-VND-02",
            "vendor_name": "Atelier Footwear & Leather Co.",
            "quantity": 18,
            "status": "Requested",
            "tracking_number": "",
            "carrier": "Pending Assignment",
            "expected_date": future_date_iso(6),
            "requested_by": "Hannah Sterling",
            "notes": "Automated reorder triggered by low-stock SNS alert.",
            "created_at": past_iso(9),
            "updated_at": past_iso(9),
        },
        {
            "store_id": "STR-NYC-5AVE",
            "shipment_id": "SHP-2026-0998",
            "sku": "ZARA-WMN-0101",
            "product_name": "Tailored Double-Breasted Blazer",
            "store_name": "Zara Fifth Avenue",
            "vendor_id": "USR-VND-01",
            "vendor_name": "Inditex Textile Supply US",
            "quantity": 30,
            "status": "Delivered",
            "tracking_number": "1Z999AA10987654321",
            "carrier": "UPS Priority Retail",
            "expected_date": future_date_iso(-1),
            "requested_by": "Hannah Sterling",
            "notes": "Received and stocked at Floor 2 Showroom.",
            "created_at": past_iso(96),
            "updated_at": past_iso(22),
        },
    ]

    orders = [
        {
            "user_id": "USR-CUST-01",
            "order_id": "ORD-2026-5001",
            "customer_name": "Olivia Hayes",
            "customer_email": "olivia.hayes@example.com",
            "store_id": "STR-NYC-SOHO",
            "store_name": "Zara SoHo Flagship",
            "sku": "ZARA-WMN-0112",
            "product_name": "High-Waist Wide-Leg Trousers",
            "size": "S",
            "quantity": 1,
            "unit_price": 69.90,
            "total_amount": 69.90,
            "status": "Reserved for Pickup",
            "created_at": past_iso(18),
        },
        {
            "user_id": "USR-CUST-02",
            "order_id": "ORD-2026-5002",
            "customer_name": "Noah Carter",
            "customer_email": "noah.carter@example.com",
            "store_id": "STR-LAX-BEVH",
            "store_name": "Zara Beverly Hills",
            "sku": "ZARA-MEN-0208",
            "product_name": "Oversized Cotton Poplin Shirt",
            "size": "M",
            "quantity": 2,
            "unit_price": 49.90,
            "total_amount": 99.80,
            "status": "Reserved for Pickup",
            "created_at": past_iso(7),
        },
    ]

    alerts = [
        {
            "alert_id": "ALT-2026-0001",
            "created_at": past_iso(24),
            "event_type": "OUT_OF_STOCK",
            "severity": "critical",
            "store_id": "STR-NYC-SOHO",
            "store_name": "Zara SoHo Flagship",
            "sku": "ZARA-OUT-0104",
            "product_name": "Belted Wool-Blend Trench Coat",
            "shipment_id": "SHP-2026-1001",
            "subject": "[CRITICAL] Out of Stock: ZARA-OUT-0104 at Zara SoHo Flagship",
            "message": "Quantity reached 0 (threshold: 10). Immediate restock dispatch recommended for Belted Wool-Blend Trench Coat.",
            "channel": "SNS_SIMULATED",
            "sns_message_id": f"sim-{uuid.uuid4()}",
            "status": "SIMULATED",
            "recipient_role": "manager,vendor,admin",
            "acknowledged": False,
        },
        {
            "alert_id": "ALT-2026-0002",
            "created_at": past_iso(16),
            "event_type": "OUT_OF_STOCK",
            "severity": "critical",
            "store_id": "STR-CHI-MAGM",
            "store_name": "Zara Magnificent Mile",
            "sku": "ZARA-KNT-0118",
            "product_name": "Cashmere-Blend Crewneck Sweater",
            "shipment_id": "SHP-2026-1003",
            "subject": "[CRITICAL] Out of Stock: ZARA-KNT-0118 at Zara Magnificent Mile",
            "message": "Quantity reached 0 (threshold: 10). Cold-weather sweater replenishment request opened.",
            "channel": "SNS_SIMULATED",
            "sns_message_id": f"sim-{uuid.uuid4()}",
            "status": "SIMULATED",
            "recipient_role": "manager,vendor,admin",
            "acknowledged": False,
        },
        {
            "alert_id": "ALT-2026-0003",
            "created_at": past_iso(10),
            "event_type": "SHIPMENT_DISPATCHED",
            "severity": "info",
            "store_id": "STR-NYC-SOHO",
            "store_name": "Zara SoHo Flagship",
            "sku": "ZARA-FTW-0301",
            "product_name": "Leather Chelsea Ankle Boots",
            "shipment_id": "SHP-2026-1002",
            "subject": "[INFO] Shipment Dispatched: SHP-2026-1002 (25 units)",
            "message": "Atelier Footwear & Leather Co. dispatched 25 units via FedEx Ground Express (Tracking: FDX-8841209341).",
            "channel": "SNS_SIMULATED",
            "sns_message_id": f"sim-{uuid.uuid4()}",
            "status": "SIMULATED",
            "recipient_role": "manager,admin",
            "acknowledged": False,
        },
        {
            "alert_id": "ALT-2026-0004",
            "created_at": past_iso(9),
            "event_type": "LOW_STOCK",
            "severity": "warning",
            "store_id": "STR-MIA-LINC",
            "store_name": "Zara Lincoln Road",
            "sku": "ZARA-FTW-0307",
            "product_name": "Brushed Suede Penny Loafers",
            "shipment_id": "SHP-2026-1005",
            "subject": "[LOW STOCK] ZARA-FTW-0307 at Zara Lincoln Road (6 left)",
            "message": "Stock level (6 units) dropped below reorder threshold (10 units). Restock request SHP-2026-1005 created.",
            "channel": "SNS_SIMULATED",
            "sns_message_id": f"sim-{uuid.uuid4()}",
            "status": "SIMULATED",
            "recipient_role": "manager,vendor,admin",
            "acknowledged": False,
        },
        {
            "alert_id": "ALT-2026-0005",
            "created_at": past_iso(22),
            "event_type": "SHIPMENT_DELIVERED",
            "severity": "success",
            "store_id": "STR-NYC-5AVE",
            "store_name": "Zara Fifth Avenue",
            "sku": "ZARA-WMN-0101",
            "product_name": "Tailored Double-Breasted Blazer",
            "shipment_id": "SHP-2026-0998",
            "subject": "[DELIVERED] Shipment SHP-2026-0998 received at Zara Fifth Avenue",
            "message": "30 units of Tailored Double-Breasted Blazer checked in and inventory balance updated.",
            "channel": "SNS_SIMULATED",
            "sns_message_id": f"sim-{uuid.uuid4()}",
            "status": "SIMULATED",
            "recipient_role": "manager,vendor,admin",
            "acknowledged": True,
        },
        {
            "alert_id": "ALT-2026-0006",
            "created_at": past_iso(6),
            "event_type": "LOW_STOCK",
            "severity": "warning",
            "store_id": "STR-LAX-BEVH",
            "store_name": "Zara Beverly Hills",
            "sku": "ZARA-OUT-0123",
            "product_name": "Cropped Faux Leather Biker Jacket",
            "shipment_id": "SHP-2026-1004",
            "subject": "[LOW STOCK] ZARA-OUT-0123 at Zara Beverly Hills (4 left)",
            "message": "Current shelf quantity (4) is below reorder threshold (10). Vendor shipment SHP-2026-1004 approved.",
            "channel": "SNS_SIMULATED",
            "sns_message_id": f"sim-{uuid.uuid4()}",
            "status": "SIMULATED",
            "recipient_role": "manager,vendor,admin",
            "acknowledged": False,
        },
    ]

    return {
        "meta": {
            "app": "StyleLane Inventory Management Cloud",
            "dataset": "Zara US Retail Apparel (Sample)",
            "seeded_at": utc_now_iso(),
        },
        "users": users,
        "inventory": inventory,
        "shipments": shipments,
        "orders": orders,
        "alerts": alerts,
    }


# ---------------------------------------------------------------------------
# Cloud Backend Abstraction (AWS DynamoDB/SNS vs Local Persistent JSON Mode)
# ---------------------------------------------------------------------------
class LocalJSONStore:
    """Thread-safe persistent JSON datastore for Local Demo Mode."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.lock = threading.RLock()
        self._ensure_initialized()

    def _ensure_initialized(self) -> None:
        with self.lock:
            if not self.path.exists() or self.path.stat().st_size == 0:
                self._write_unlocked(build_seed_data())
                logger.info("Initialized local demo store at %s", self.path)

    def _read_unlocked(self) -> Dict[str, Any]:
        with self.path.open("r", encoding="utf-8") as fh:
            return json.load(fh)

    def _write_unlocked(self, data: Dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.path.with_suffix(".json.tmp")
        with tmp_path.open("w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2, ensure_ascii=False)
        tmp_path.replace(self.path)

    def read(self) -> Dict[str, Any]:
        with self.lock:
            return self._read_unlocked()

    def update(self, mutator) -> Any:
        with self.lock:
            data = self._read_unlocked()
            result = mutator(data)
            self._write_unlocked(data)
            return result

    def reset(self) -> Dict[str, Any]:
        with self.lock:
            seed = build_seed_data()
            self._write_unlocked(seed)
            return seed


class CloudServiceManager:
    """
    Separates AWS Mode (Boto3 default credential chain -> DynamoDB & SNS)
    from Local Demo Mode (instance/demo_data.json + simulated SNS).
    """

    def __init__(self) -> None:
        self.local_store = LocalJSONStore(DEMO_DATA_PATH)
        self.mode = "local"  # 'local' | 'aws'
        self.mode_reason = "Local demo mode active (instance/demo_data.json)"
        self.dynamodb = None
        self.sns_client = None
        self.tables: Dict[str, Any] = {}
        self.init_error: Optional[str] = None
        self._initialize_backend()

    def _initialize_backend(self) -> None:
        boto_cfg = BotoConfig(
            region_name=AWS_REGION,
            connect_timeout=3,
            read_timeout=5,
            retries={"max_attempts": 1, "mode": "standard"},
        )

        if REQUESTED_APP_MODE == "local":
            self.mode = "local"
            self.mode_reason = "APP_MODE=local configured; using instance/demo_data.json."
            logger.info(self.mode_reason)
            return

        session_obj = boto3.Session(region_name=AWS_REGION)
        creds = session_obj.get_credentials()

        if REQUESTED_APP_MODE == "aws":
            # Strict AWS mode: use IAM role / default credential chain explicitly.
            try:
                self.dynamodb = session_obj.resource("dynamodb", config=boto_cfg)
                self.sns_client = session_obj.client("sns", config=boto_cfg)
                self.tables = {
                    "users": self.dynamodb.Table(TABLE_USERS),
                    "inventory": self.dynamodb.Table(TABLE_INVENTORY),
                    "shipments": self.dynamodb.Table(TABLE_SHIPMENTS),
                    "alerts": self.dynamodb.Table(TABLE_ALERTS),
                    "orders": self.dynamodb.Table(TABLE_ORDERS),
                }
                # Verify table accessibility via non-destructive metadata read
                self.tables["inventory"].load()
                self.mode = "aws"
                self.mode_reason = f"Connected to Amazon DynamoDB ({AWS_REGION}) via IAM default credential chain."
                logger.info(self.mode_reason)
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                self.mode = "aws"
                self.init_error = str(exc)
                self.mode_reason = f"AWS mode requested but DynamoDB connection failed: {exc}"
                logger.error(self.mode_reason)
            return

        # APP_MODE == 'auto': only switch to AWS if credentials exist AND table responds cleanly.
        if creds is None:
            self.mode = "local"
            self.mode_reason = (
                "No AWS credentials detected in default provider chain; running persistent Local Demo Mode."
            )
            logger.info(self.mode_reason)
            return

        try:
            ddb = session_obj.resource("dynamodb", config=boto_cfg)
            inv_table = ddb.Table(TABLE_INVENTORY)
            inv_table.load()
            self.dynamodb = ddb
            self.sns_client = session_obj.client("sns", config=boto_cfg)
            self.tables = {
                "users": ddb.Table(TABLE_USERS),
                "inventory": inv_table,
                "shipments": ddb.Table(TABLE_SHIPMENTS),
                "alerts": ddb.Table(TABLE_ALERTS),
                "orders": ddb.Table(TABLE_ORDERS),
            }
            self.mode = "aws"
            self.mode_reason = f"Auto-detected AWS IAM credentials & DynamoDB table '{TABLE_INVENTORY}' ({AWS_REGION})."
            logger.info(self.mode_reason)
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            self.mode = "local"
            self.mode_reason = f"AWS resources unavailable ({type(exc).__name__}); running persistent Local Demo Mode."
            logger.warning(self.mode_reason)

    # ---- Status summary (safe to expose, zero secrets) ----
    def status(self) -> Dict[str, Any]:
        return {
            "mode": self.mode,
            "requested_mode": REQUESTED_APP_MODE,
            "mode_reason": self.mode_reason,
            "init_error": self.init_error,
            "aws_region": AWS_REGION,
            "auth_method": "IAM Role / Boto3 Default Credential Chain" if self.mode == "aws" else "Local Demo Store (No AWS credentials used)",
            "tables": {
                "users": TABLE_USERS,
                "inventory": TABLE_INVENTORY,
                "shipments": TABLE_SHIPMENTS,
                "alerts": TABLE_ALERTS,
                "orders": TABLE_ORDERS,
            },
            "sns_topic_configured": bool(SNS_TOPIC_ARN),
            "sns_topic_arn_masked": (
                SNS_TOPIC_ARN[:24] + "..." + SNS_TOPIC_ARN[-16:]
                if len(SNS_TOPIC_ARN) > 45
                else (SNS_TOPIC_ARN or "Not configured (local simulation)")
            ),
            "demo_store_path": "instance/demo_data.json",
            "allow_demo_switch": ALLOW_DEMO_SWITCH and self.mode == "local",
        }

    # ---- DynamoDB Scan Helper ----
    def _scan_all(self, table_name: str) -> List[Dict[str, Any]]:
        table = self.tables[table_name]
        items: List[Dict[str, Any]] = []
        resp = table.scan()
        items.extend(resp.get("Items", []))
        while "LastEvaluatedKey" in resp:
            resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
            items.extend(resp.get("Items", []))
        return [from_dynamo(i) for i in items]

    # ---- USERS ----
    def list_users(self) -> List[Dict[str, Any]]:
        if self.mode == "aws":
            return self._scan_all("users")
        return self.local_store.read().get("users", [])

    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        if self.mode == "aws":
            resp = self.tables["users"].get_item(Key={"user_id": user_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        return next((u for u in self.local_store.read().get("users", []) if u["user_id"] == user_id), None)

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = email.strip().lower()
        return next((u for u in self.list_users() if u.get("email", "").lower() == target), None)

    def save_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        if self.mode == "aws":
            self.tables["users"].put_item(Item=to_dynamo(user))
            return user

        def _mut(data):
            users = data.setdefault("users", [])
            for i, existing in enumerate(users):
                if existing["user_id"] == user["user_id"]:
                    users[i] = user
                    return user
            users.append(user)
            return user

        return self.local_store.update(_mut)

    def delete_user(self, user_id: str) -> bool:
        if self.mode == "aws":
            self.tables["users"].delete_item(Key={"user_id": user_id})
            return True

        def _mut(data):
            users = data.get("users", [])
            new_users = [u for u in users if u["user_id"] != user_id]
            changed = len(new_users) != len(users)
            data["users"] = new_users
            return changed

        return self.local_store.update(_mut)

    # ---- INVENTORY ----
    def list_inventory(self) -> List[Dict[str, Any]]:
        if self.mode == "aws":
            return self._scan_all("inventory")
        return self.local_store.read().get("inventory", [])

    def get_inventory_item(self, store_id: str, sku: str) -> Optional[Dict[str, Any]]:
        if self.mode == "aws":
            resp = self.tables["inventory"].get_item(Key={"store_id": store_id, "sku": sku})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        return next(
            (
                i
                for i in self.local_store.read().get("inventory", [])
                if i["store_id"] == store_id and i["sku"] == sku
            ),
            None,
        )

    def save_inventory_item(self, item: Dict[str, Any]) -> Dict[str, Any]:
        if self.mode == "aws":
            self.tables["inventory"].put_item(Item=to_dynamo(item))
            return item

        def _mut(data):
            inv = data.setdefault("inventory", [])
            for i, existing in enumerate(inv):
                if existing["store_id"] == item["store_id"] and existing["sku"] == item["sku"]:
                    inv[i] = item
                    return item
            inv.append(item)
            return item

        return self.local_store.update(_mut)

    def delete_inventory_item(self, store_id: str, sku: str) -> bool:
        if self.mode == "aws":
            self.tables["inventory"].delete_item(Key={"store_id": store_id, "sku": sku})
            return True

        def _mut(data):
            inv = data.get("inventory", [])
            filtered = [i for i in inv if not (i["store_id"] == store_id and i["sku"] == sku)]
            changed = len(filtered) != len(inv)
            data["inventory"] = filtered
            return changed

        return self.local_store.update(_mut)

    # ---- SHIPMENTS ----
    def list_shipments(self) -> List[Dict[str, Any]]:
        if self.mode == "aws":
            return self._scan_all("shipments")
        return self.local_store.read().get("shipments", [])

    def get_shipment(self, store_id: str, shipment_id: str) -> Optional[Dict[str, Any]]:
        if self.mode == "aws":
            resp = self.tables["shipments"].get_item(Key={"store_id": store_id, "shipment_id": shipment_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        return next(
            (
                s
                for s in self.local_store.read().get("shipments", [])
                if s["store_id"] == store_id and s["shipment_id"] == shipment_id
            ),
            None,
        )

    def save_shipment(self, shipment: Dict[str, Any]) -> Dict[str, Any]:
        if self.mode == "aws":
            self.tables["shipments"].put_item(Item=to_dynamo(shipment))
            return shipment

        def _mut(data):
            ships = data.setdefault("shipments", [])
            for i, existing in enumerate(ships):
                if (
                    existing["store_id"] == shipment["store_id"]
                    and existing["shipment_id"] == shipment["shipment_id"]
                ):
                    ships[i] = shipment
                    return shipment
            ships.insert(0, shipment)
            return shipment

        return self.local_store.update(_mut)

    def delete_shipment(self, store_id: str, shipment_id: str) -> bool:
        if self.mode == "aws":
            self.tables["shipments"].delete_item(Key={"store_id": store_id, "shipment_id": shipment_id})
            return True

        def _mut(data):
            ships = data.get("shipments", [])
            filtered = [
                s for s in ships if not (s["store_id"] == store_id and s["shipment_id"] == shipment_id)
            ]
            changed = len(filtered) != len(ships)
            data["shipments"] = filtered
            return changed

        return self.local_store.update(_mut)

    # ---- ORDERS ----
    def list_orders(self) -> List[Dict[str, Any]]:
        if self.mode == "aws":
            return self._scan_all("orders")
        return self.local_store.read().get("orders", [])

    def save_order(self, order: Dict[str, Any]) -> Dict[str, Any]:
        if self.mode == "aws":
            self.tables["orders"].put_item(Item=to_dynamo(order))
            return order

        def _mut(data):
            orders = data.setdefault("orders", [])
            orders.insert(0, order)
            return order

        return self.local_store.update(_mut)

    # ---- ALERTS & SNS ----
    def list_alerts(self) -> List[Dict[str, Any]]:
        if self.mode == "aws":
            alerts = self._scan_all("alerts")
            alerts.sort(key=lambda a: a.get("created_at", ""), reverse=True)
            return alerts
        alerts = self.local_store.read().get("alerts", [])
        return sorted(alerts, key=lambda a: a.get("created_at", ""), reverse=True)

    def save_alert(self, alert: Dict[str, Any]) -> Dict[str, Any]:
        if self.mode == "aws":
            self.tables["alerts"].put_item(Item=to_dynamo(alert))
            return alert

        def _mut(data):
            alerts = data.setdefault("alerts", [])
            for i, existing in enumerate(alerts):
                if existing["alert_id"] == alert["alert_id"]:
                    alerts[i] = alert
                    return alert
            alerts.insert(0, alert)
            return alert

        return self.local_store.update(_mut)

    def acknowledge_alert(self, alert_id: str) -> Optional[Dict[str, Any]]:
        alerts = self.list_alerts()
        target = next((a for a in alerts if a["alert_id"] == alert_id), None)
        if not target:
            return None
        target["acknowledged"] = True
        target["acknowledged_at"] = utc_now_iso()
        return self.save_alert(target)

    def publish_sns_notification(
        self,
        *,
        event_type: str,
        severity: str,
        subject: str,
        message: str,
        store_id: str = "ALL",
        store_name: str = "All Zara US Stores",
        sku: str = "",
        product_name: str = "",
        shipment_id: str = "",
        recipient_role: str = "manager,admin",
    ) -> Dict[str, Any]:
        """
        Publish an event to Amazon SNS when in AWS mode with SNS_TOPIC_ARN configured,
        or simulate and persist the notification cleanly in Local Demo Mode.
        """
        alert_id = f"ALT-{datetime.now(timezone.utc).strftime('%Y')}-{uuid.uuid4().hex[:6].upper()}"
        created_at = utc_now_iso()
        payload = {
            "event_type": event_type,
            "severity": severity,
            "store_id": store_id,
            "store_name": store_name,
            "sku": sku,
            "product_name": product_name,
            "shipment_id": shipment_id,
            "message": message,
            "timestamp": created_at,
        }

        channel = "SNS_SIMULATED"
        sns_status = "SIMULATED"
        message_id = f"sim-{uuid.uuid4()}"

        if self.mode == "aws" and SNS_TOPIC_ARN and self.sns_client is not None:
            try:
                resp = self.sns_client.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=json.dumps(payload, indent=2),
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "severity": {"DataType": "String", "StringValue": severity},
                        "store_id": {"DataType": "String", "StringValue": store_id or "ALL"},
                    },
                )
                channel = "SNS_LIVE"
                sns_status = "SENT"
                message_id = resp.get("MessageId", message_id)
                logger.info("Published live SNS alert %s (%s)", alert_id, message_id)
            except (ClientError, BotoCoreError) as exc:
                channel = "SNS_LIVE"
                sns_status = "FAILED"
                message_id = f"err-{uuid.uuid4().hex[:8]}"
                payload["error"] = str(exc)
                logger.error("SNS publish failed for %s: %s", alert_id, exc)
        else:
            logger.info("Simulated SNS notification [%s] %s", event_type, subject)

        alert = {
            "alert_id": alert_id,
            "created_at": created_at,
            "event_type": event_type,
            "severity": severity,
            "store_id": store_id,
            "store_name": store_name,
            "sku": sku,
            "product_name": product_name,
            "shipment_id": shipment_id,
            "subject": subject,
            "message": message,
            "channel": channel,
            "sns_message_id": message_id,
            "status": sns_status,
            "recipient_role": recipient_role,
            "acknowledged": False,
        }
        return self.save_alert(alert)


cloud = CloudServiceManager()


# ---------------------------------------------------------------------------
# Auth & Authorization Decorators
# ---------------------------------------------------------------------------
def get_current_user() -> Optional[Dict[str, Any]]:
    uid = session.get("user_id")
    if not uid:
        return None
    user = cloud.get_user_by_id(uid)
    if not user or user.get("status") != "active":
        session.clear()
        return None
    return user


def api_auth_required(roles: Optional[List[str]] = None):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = get_current_user()
            if not user:
                return jsonify({"error": "Authentication required. Please sign in."}), 401
            if roles and user.get("role") not in roles:
                return jsonify({"error": f"Forbidden: requires role in {roles}."}), 403
            return fn(*args, **kwargs)

        return wrapper

    return decorator


def page_role_required(roles: List[str]):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = get_current_user()
            if not user:
                return redirect(url_for("login_page", next=request.path))
            if user.get("role") not in roles:
                return redirect(ROLE_HOME.get(user.get("role", "customer"), "/"))
            return fn(*args, **kwargs)

        return wrapper

    return decorator


def maybe_trigger_stock_alert(item: Dict[str, Any], previous_qty: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """Emit automated SNS alert when quantity is at/below reorder threshold."""
    qty = int(item.get("quantity", 0))
    threshold = int(item.get("reorder_threshold", 0))
    if qty > threshold:
        return None

    # Only skip duplicate alert if stock increased while still above 0 and wasn't newly crossed?
    # Better: trigger whenever stock drops or is newly saved at/below threshold.
    if previous_qty is not None and qty > previous_qty and qty > 0:
        return None

    if qty <= 0:
        return cloud.publish_sns_notification(
            event_type="OUT_OF_STOCK",
            severity="critical",
            store_id=item["store_id"],
            store_name=item.get("store_name", item["store_id"]),
            sku=item["sku"],
            product_name=item["product_name"],
            subject=f"[CRITICAL] Out of Stock: {item['sku']} at {item.get('store_name', item['store_id'])}",
            message=(
                f"Inventory for {item['product_name']} ({item['sku']}) dropped to 0 units "
                f"(reorder threshold: {threshold}). Immediate replenishment required."
            ),
            recipient_role="manager,vendor,admin",
        )
    return cloud.publish_sns_notification(
        event_type="LOW_STOCK",
        severity="warning",
        store_id=item["store_id"],
        store_name=item.get("store_name", item["store_id"]),
        sku=item["sku"],
        product_name=item["product_name"],
        subject=f"[LOW STOCK] {item['sku']} at {item.get('store_name', item['store_id'])} ({qty} left)",
        message=(
            f"{item['product_name']} ({item['sku']}) is at {qty} units, at or below reorder "
            f"threshold ({threshold}). Consider dispatching a restock shipment."
        ),
        recipient_role="manager,vendor,admin",
    )


def enrich_inventory_item(item: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(item)
    qty = int(out.get("quantity", 0))
    thr = int(out.get("reorder_threshold", 0))
    out["quantity"] = qty
    out["reorder_threshold"] = thr
    out["unit_price"] = round(float(out.get("unit_price", 0)), 2)
    out["stock_status"] = compute_stock_status(qty, thr)
    out["inventory_value"] = round(qty * out["unit_price"], 2)
    return out


# ---------------------------------------------------------------------------
# Error Handlers (JSON for /api/*, friendly HTML/redirect for pages)
# ---------------------------------------------------------------------------
@app.errorhandler(404)
def handle_404(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Endpoint not found."}), 404
    return redirect(url_for("index"))


@app.errorhandler(500)
def handle_500(err):
    logger.exception("Unhandled server error: %s", err)
    if request.path.startswith("/api/"):
        return jsonify({"error": "Internal server error."}), 500
    return render_template("index.html", system_status=cloud.status(), user=get_current_user()), 500


@app.context_processor
def inject_globals():
    user = get_current_user()
    return {
        "current_user": public_user(user) if user else None,
        "system_status": cloud.status(),
        "stores": ZARA_US_STORES,
        "categories": CATEGORIES,
    }


# ---------------------------------------------------------------------------
# Frontend Page Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    inv = [enrich_inventory_item(i) for i in cloud.list_inventory()]
    shipments = cloud.list_shipments()
    alerts = cloud.list_alerts()
    summary = {
        "total_stores": len(ZARA_US_STORES),
        "total_skus": len({i["sku"] for i in inv}),
        "total_units": sum(i["quantity"] for i in inv),
        "low_stock": sum(1 for i in inv if i["stock_status"] in ("low", "out")),
        "active_shipments": sum(1 for s in shipments if s["status"] not in ("Delivered", "Cancelled")),
        "total_alerts": len(alerts),
    }
    return render_template("index.html", summary=summary)


@app.route("/login")
def login_page():
    user = get_current_user()
    if user and not request.args.get("switch"):
        return redirect(ROLE_HOME.get(user["role"], "/"))
    return render_template("login.html", next_url=request.args.get("next", ""))


@app.route("/customer")
def customer_page():
    return render_template("customer.html")


@app.route("/manager")
@page_role_required(["manager", "admin"])
def manager_page():
    return render_template("manager.html")


@app.route("/vendor")
@page_role_required(["vendor", "admin"])
def vendor_page():
    return render_template("vendor.html")


@app.route("/admin")
@page_role_required(["admin"])
def admin_page():
    return render_template("admin.html")


# ---------------------------------------------------------------------------
# API: Health, Stores & Auth
# ---------------------------------------------------------------------------
@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify(
        {
            "ok": True,
            "service": "StyleLane Inventory Management Cloud Application",
            "timestamp": utc_now_iso(),
            **cloud.status(),
        }
    )


@app.route("/api/stores", methods=["GET"])
def api_stores():
    inv = [enrich_inventory_item(i) for i in cloud.list_inventory()]
    enriched = []
    for st in ZARA_US_STORES:
        items = [i for i in inv if i["store_id"] == st["store_id"]]
        enriched.append(
            {
                **st,
                "sku_count": len(items),
                "total_units": sum(i["quantity"] for i in items),
                "inventory_value": round(sum(i["inventory_value"] for i in items), 2),
                "low_stock_count": sum(1 for i in items if i["stock_status"] == "low"),
                "out_of_stock_count": sum(1 for i in items if i["stock_status"] == "out"),
            }
        )
    return jsonify({"stores": enriched})


@app.route("/api/auth/me", methods=["GET"])
def api_auth_me():
    user = get_current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None})
    return jsonify({"authenticated": True, "user": public_user(user)})


@app.route("/api/auth/login", methods=["POST"])
def api_auth_login():
    data = request.get_json(silent=True) or {}
    email = str(data.get("email", "")).strip().lower()
    password = str(data.get("password", ""))

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = cloud.get_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401
    if user.get("status") != "active":
        return jsonify({"error": "Account is deactivated. Contact an administrator."}), 403

    session["user_id"] = user["user_id"]
    session["role"] = user["role"]
    return jsonify({"user": public_user(user), "redirect": ROLE_HOME.get(user["role"], "/")})


@app.route("/api/auth/demo-login", methods=["POST"])
def api_auth_demo_login():
    if not (ALLOW_DEMO_SWITCH and cloud.mode == "local"):
        return jsonify({"error": "Quick demo role switching is disabled in AWS production mode."}), 403

    data = request.get_json(silent=True) or {}
    role = str(data.get("role", "")).strip().lower()
    if role not in ALLOWED_ROLES:
        return jsonify({"error": "Invalid role requested."}), 400

    users = [u for u in cloud.list_users() if u.get("role") == role and u.get("status") == "active"]
    if not users:
        return jsonify({"error": f"No active demo user found for role '{role}'."}), 404

    user = users[0]
    session["user_id"] = user["user_id"]
    session["role"] = user["role"]
    return jsonify({"user": public_user(user), "redirect": ROLE_HOME.get(role, "/")})


@app.route("/api/auth/register", methods=["POST"])
def api_auth_register():
    data = request.get_json(silent=True) or {}
    name = str(data.get("name", "")).strip()
    email = str(data.get("email", "")).strip().lower()
    password = str(data.get("password", ""))
    preferred_store = str(data.get("store_id", "STR-NYC-SOHO")).strip()

    if len(name) < 2:
        return jsonify({"error": "Please enter your full name."}), 400
    if "@" not in email or "." not in email:
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters."}), 400
    if cloud.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    if preferred_store not in STORE_MAP:
        preferred_store = "STR-NYC-SOHO"

    new_user = {
        "user_id": f"USR-CUST-{uuid.uuid4().hex[:6].upper()}",
        "email": email,
        "name": name,
        "password_hash": generate_password_hash(password),
        "role": "customer",
        "store_id": preferred_store,
        "company": None,
        "status": "active",
        "created_at": utc_now_iso(),
    }
    cloud.save_user(new_user)
    session["user_id"] = new_user["user_id"]
    session["role"] = "customer"
    return jsonify({"user": public_user(new_user), "redirect": "/customer"}), 201


@app.route("/api/auth/logout", methods=["POST"])
def api_auth_logout():
    session.clear()
    return jsonify({"ok": True, "redirect": "/"})


# ---------------------------------------------------------------------------
# API: Inventory CRUD & Multi-Store Queries
# ---------------------------------------------------------------------------
@app.route("/api/inventory", methods=["GET"])
def api_inventory_list():
    store_id = request.args.get("store_id", "").strip()
    category = request.args.get("category", "").strip()
    status_filter = request.args.get("status", "").strip().lower()
    query = request.args.get("q", "").strip().lower()

    items = [enrich_inventory_item(i) for i in cloud.list_inventory()]
    if store_id:
        items = [i for i in items if i["store_id"] == store_id]
    if category and category.lower() != "all":
        items = [i for i in items if i.get("category", "").lower() == category.lower()]
    if status_filter and status_filter != "all":
        if status_filter == "alert":
            items = [i for i in items if i["stock_status"] in ("low", "out")]
        else:
            items = [i for i in items if i["stock_status"] == status_filter]
    if query:
        items = [
            i
            for i in items
            if query in i.get("sku", "").lower()
            or query in i.get("product_name", "").lower()
            or query in i.get("color", "").lower()
            or query in i.get("category", "").lower()
            or query in i.get("store_name", "").lower()
        ]

    # Sort critical items first when viewing manager/alert mode, else by name
    order_rank = {"out": 0, "low": 1, "healthy": 2}
    sort_by = request.args.get("sort", "status")
    if sort_by == "price_asc":
        items.sort(key=lambda x: x["unit_price"])
    elif sort_by == "price_desc":
        items.sort(key=lambda x: x["unit_price"], reverse=True)
    elif sort_by == "name":
        items.sort(key=lambda x: x["product_name"])
    elif sort_by == "qty_asc":
        items.sort(key=lambda x: x["quantity"])
    else:
        items.sort(key=lambda x: (order_rank.get(x["stock_status"], 9), x["store_id"], x["product_name"]))

    return jsonify({"items": items, "count": len(items)})


@app.route("/api/inventory/<store_id>/<sku>", methods=["GET"])
def api_inventory_detail(store_id: str, sku: str):
    item = cloud.get_inventory_item(store_id, sku)
    if not item:
        return jsonify({"error": "Inventory item not found."}), 404
    cross_store = [
        {
            "store_id": i["store_id"],
            "store_name": i["store_name"],
            "city": i["city"],
            "state": i["state"],
            "quantity": int(i["quantity"]),
            "stock_status": compute_stock_status(int(i["quantity"]), int(i["reorder_threshold"])),
        }
        for i in cloud.list_inventory()
        if i["sku"] == sku
    ]
    return jsonify({"item": enrich_inventory_item(item), "availability": cross_store})


@app.route("/api/inventory", methods=["POST"])
@api_auth_required(["manager", "admin"])
def api_inventory_create():
    data = request.get_json(silent=True) or {}
    store_id = str(data.get("store_id", "")).strip()
    sku = str(data.get("sku", "")).strip().upper()
    product_name = str(data.get("product_name", "")).strip()
    category = str(data.get("category", "Women")).strip()

    if store_id not in STORE_MAP:
        return jsonify({"error": "Please select a valid Zara US store."}), 400
    if not sku or len(sku) < 3:
        return jsonify({"error": "A valid SKU (min 3 characters) is required."}), 400
    if not product_name:
        return jsonify({"error": "Product name is required."}), 400

    if cloud.get_inventory_item(store_id, sku):
        return jsonify({"error": f"SKU '{sku}' already exists at {STORE_MAP[store_id]['store_name']}."}), 409

    try:
        quantity = int(data.get("quantity", 0))
        reorder_threshold = int(data.get("reorder_threshold", 10))
        unit_price = round(float(data.get("unit_price", 0)), 2)
    except (TypeError, ValueError):
        return jsonify({"error": "Quantity, reorder threshold, and unit price must be valid numbers."}), 400

    if quantity < 0 or reorder_threshold < 0 or unit_price <= 0:
        return jsonify({"error": "Quantity/threshold must be >= 0 and unit price must be > 0."}), 400

    vendor_id = str(data.get("vendor_id", "USR-VND-01")).strip()
    vendor_user = cloud.get_user_by_id(vendor_id)
    vendor_name = vendor_user.get("company") or vendor_user.get("name") if vendor_user else "Inditex Textile Supply US"

    store = STORE_MAP[store_id]
    item = {
        "store_id": store_id,
        "sku": sku,
        "product_name": product_name,
        "category": category if category in CATEGORIES else "Women",
        "sub_category": str(data.get("sub_category", "Apparel")).strip() or "Apparel",
        "size_range": str(data.get("size_range", "XS–XL")).strip() or "XS–XL",
        "color": str(data.get("color", "Neutral")).strip() or "Neutral",
        "season": str(data.get("season", "FW26")).strip() or "FW26",
        "store_name": store["store_name"],
        "city": store["city"],
        "state": store["state"],
        "quantity": quantity,
        "reorder_threshold": reorder_threshold,
        "unit_price": unit_price,
        "vendor_id": vendor_id,
        "vendor_name": vendor_name,
        "image_url": category_image(category),
        "description": str(data.get("description", "Zara US seasonal collection piece.")).strip(),
        "last_restocked_at": utc_now_iso(),
        "updated_at": utc_now_iso(),
    }
    cloud.save_inventory_item(item)
    alert = maybe_trigger_stock_alert(item, previous_qty=None)
    return jsonify({"item": enrich_inventory_item(item), "alert": alert}), 201


@app.route("/api/inventory/<store_id>/<sku>", methods=["PUT"])
@api_auth_required(["manager", "admin"])
def api_inventory_update(store_id: str, sku: str):
    item = cloud.get_inventory_item(store_id, sku)
    if not item:
        return jsonify({"error": "Inventory item not found."}), 404

    data = request.get_json(silent=True) or {}
    prev_qty = int(item.get("quantity", 0))

    try:
        if "quantity" in data:
            qty = int(data["quantity"])
            if qty < 0:
                return jsonify({"error": "Quantity cannot be negative."}), 400
            item["quantity"] = qty
        if "reorder_threshold" in data:
            thr = int(data["reorder_threshold"])
            if thr < 0:
                return jsonify({"error": "Reorder threshold cannot be negative."}), 400
            item["reorder_threshold"] = thr
        if "unit_price" in data:
            price = round(float(data["unit_price"]), 2)
            if price <= 0:
                return jsonify({"error": "Unit price must be greater than 0."}), 400
            item["unit_price"] = price
    except (TypeError, ValueError):
        return jsonify({"error": "Invalid numeric value provided."}), 400

    for field in ("product_name", "category", "sub_category", "size_range", "color", "season", "description"):
        if field in data and str(data[field]).strip():
            item[field] = str(data[field]).strip()
    if "category" in data:
        item["image_url"] = category_image(item["category"])
    if int(item["quantity"]) > prev_qty:
        item["last_restocked_at"] = utc_now_iso()
    item["updated_at"] = utc_now_iso()

    cloud.save_inventory_item(item)
    alert = maybe_trigger_stock_alert(item, previous_qty=prev_qty)
    return jsonify({"item": enrich_inventory_item(item), "alert": alert})


@app.route("/api/inventory/<store_id>/<sku>/adjust", methods=["PATCH"])
@api_auth_required(["manager", "admin"])
def api_inventory_adjust(store_id: str, sku: str):
    item = cloud.get_inventory_item(store_id, sku)
    if not item:
        return jsonify({"error": "Inventory item not found."}), 404

    data = request.get_json(silent=True) or {}
    try:
        delta = int(data.get("delta", 0))
    except (TypeError, ValueError):
        return jsonify({"error": "Delta must be an integer."}), 400

    prev_qty = int(item.get("quantity", 0))
    new_qty = max(0, prev_qty + delta)
    item["quantity"] = new_qty
    if delta > 0:
        item["last_restocked_at"] = utc_now_iso()
    item["updated_at"] = utc_now_iso()

    cloud.save_inventory_item(item)
    alert = maybe_trigger_stock_alert(item, previous_qty=prev_qty)
    return jsonify({"item": enrich_inventory_item(item), "alert": alert, "previous_quantity": prev_qty})


@app.route("/api/inventory/<store_id>/<sku>", methods=["DELETE"])
@api_auth_required(["manager", "admin"])
def api_inventory_delete(store_id: str, sku: str):
    if not cloud.get_inventory_item(store_id, sku):
        return jsonify({"error": "Inventory item not found."}), 404
    cloud.delete_inventory_item(store_id, sku)
    return jsonify({"ok": True, "deleted": {"store_id": store_id, "sku": sku}})


# ---------------------------------------------------------------------------
# API: Customer Orders / Store Pickup Reservations
# ---------------------------------------------------------------------------
@app.route("/api/orders", methods=["GET"])
@api_auth_required(["customer", "manager", "admin"])
def api_orders_list():
    user = get_current_user()
    orders = cloud.list_orders()
    if user["role"] == "customer":
        orders = [o for o in orders if o.get("user_id") == user["user_id"]]
    elif user["role"] == "manager" and request.args.get("store_id"):
        orders = [o for o in orders if o.get("store_id") == request.args.get("store_id")]
    orders.sort(key=lambda o: o.get("created_at", ""), reverse=True)
    return jsonify({"orders": orders})


@app.route("/api/orders", methods=["POST"])
@api_auth_required(["customer", "admin"])
def api_orders_create():
    user = get_current_user()
    data = request.get_json(silent=True) or {}
    store_id = str(data.get("store_id", "")).strip()
    sku = str(data.get("sku", "")).strip()
    size = str(data.get("size", "M")).strip() or "M"
    try:
        qty = int(data.get("quantity", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Quantity must be an integer."}), 400

    if qty <= 0 or qty > 20:
        return jsonify({"error": "Order quantity must be between 1 and 20."}), 400

    item = cloud.get_inventory_item(store_id, sku)
    if not item:
        return jsonify({"error": "Selected product was not found at this store."}), 404

    prev_qty = int(item.get("quantity", 0))
    if prev_qty < qty:
        return jsonify({"error": f"Insufficient stock. Only {prev_qty} unit(s) available."}), 409

    # Decrement inventory
    item["quantity"] = prev_qty - qty
    item["updated_at"] = utc_now_iso()
    cloud.save_inventory_item(item)

    unit_price = round(float(item["unit_price"]), 2)
    order = {
        "user_id": user["user_id"],
        "order_id": f"ORD-2026-{uuid.uuid4().hex[:5].upper()}",
        "customer_name": user["name"],
        "customer_email": user["email"],
        "store_id": store_id,
        "store_name": item["store_name"],
        "sku": sku,
        "product_name": item["product_name"],
        "size": size,
        "quantity": qty,
        "unit_price": unit_price,
        "total_amount": round(unit_price * qty, 2),
        "status": "Reserved for Pickup",
        "created_at": utc_now_iso(),
    }
    cloud.save_order(order)

    # Order confirmation notification
    cloud.publish_sns_notification(
        event_type="ORDER_PLACED",
        severity="info",
        store_id=store_id,
        store_name=item["store_name"],
        sku=sku,
        product_name=item["product_name"],
        subject=f"[ORDER] {order['order_id']} reserved at {item['store_name']}",
        message=f"{user['name']} reserved {qty}x {item['product_name']} (Size {size}) for pickup. Remaining stock: {item['quantity']}.",
        recipient_role="manager,admin",
    )

    stock_alert = maybe_trigger_stock_alert(item, previous_qty=prev_qty)
    return jsonify(
        {
            "order": order,
            "updated_inventory": enrich_inventory_item(item),
            "stock_alert_triggered": stock_alert,
        }
    ), 201


# ---------------------------------------------------------------------------
# API: Vendor Shipments & Restock Requests
# ---------------------------------------------------------------------------
@app.route("/api/shipments", methods=["GET"])
@api_auth_required(["manager", "vendor", "admin"])
def api_shipments_list():
    user = get_current_user()
    store_id = request.args.get("store_id", "").strip()
    status = request.args.get("status", "").strip()
    shipments = cloud.list_shipments()

    if user["role"] == "vendor" and request.args.get("all") != "true":
        shipments = [s for s in shipments if s.get("vendor_id") == user["user_id"]]
    if store_id:
        shipments = [s for s in shipments if s.get("store_id") == store_id]
    if status and status.lower() != "all":
        shipments = [s for s in shipments if s.get("status", "").lower() == status.lower()]

    shipments.sort(key=lambda s: s.get("updated_at", s.get("created_at", "")), reverse=True)
    return jsonify({"shipments": shipments, "count": len(shipments)})


@app.route("/api/shipments", methods=["POST"])
@api_auth_required(["manager", "vendor", "admin"])
def api_shipments_create():
    user = get_current_user()
    data = request.get_json(silent=True) or {}
    store_id = str(data.get("store_id", "")).strip()
    sku = str(data.get("sku", "")).strip().upper()

    if store_id not in STORE_MAP:
        return jsonify({"error": "Invalid target store ID."}), 400
    item = cloud.get_inventory_item(store_id, sku)
    if not item:
        return jsonify({"error": f"SKU '{sku}' does not exist at {STORE_MAP[store_id]['store_name']}."}), 404

    try:
        quantity = int(data.get("quantity", 20))
    except (TypeError, ValueError):
        return jsonify({"error": "Quantity must be an integer."}), 400
    if quantity <= 0 or quantity > 5000:
        return jsonify({"error": "Shipment quantity must be between 1 and 5000."}), 400

    vendor_id = str(data.get("vendor_id") or item.get("vendor_id") or "USR-VND-01").strip()
    vendor_user = cloud.get_user_by_id(vendor_id)
    vendor_name = (
        vendor_user.get("company") or vendor_user.get("name")
        if vendor_user
        else item.get("vendor_name", "Inditex Textile Supply US")
    )

    initial_status = str(data.get("status", "Requested")).strip()
    if user["role"] == "vendor" and initial_status in ("Approved", "Dispatched", "In Transit"):
        status = initial_status
    else:
        status = "Requested"

    shipment = {
        "store_id": store_id,
        "shipment_id": f"SHP-2026-{uuid.uuid4().hex[:4].upper()}",
        "sku": sku,
        "product_name": item["product_name"],
        "store_name": STORE_MAP[store_id]["store_name"],
        "vendor_id": vendor_id,
        "vendor_name": vendor_name,
        "quantity": quantity,
        "status": status,
        "tracking_number": str(data.get("tracking_number", "")).strip(),
        "carrier": str(data.get("carrier", "Pending Assignment")).strip() or "Pending Assignment",
        "expected_date": str(data.get("expected_date", future_date_iso(5))).strip() or future_date_iso(5),
        "requested_by": user["name"],
        "notes": str(data.get("notes", "")).strip(),
        "created_at": utc_now_iso(),
        "updated_at": utc_now_iso(),
    }
    cloud.save_shipment(shipment)

    event = "SHIPMENT_DISPATCHED" if status == "Dispatched" else "SHIPMENT_REQUESTED"
    alert = cloud.publish_sns_notification(
        event_type=event,
        severity="info",
        store_id=store_id,
        store_name=shipment["store_name"],
        sku=sku,
        product_name=item["product_name"],
        shipment_id=shipment["shipment_id"],
        subject=f"[RESTOCK] {shipment['shipment_id']} ({status}): {quantity}x {sku}",
        message=(
            f"{user['name']} created restock shipment {shipment['shipment_id']} for {quantity} units "
            f"of {item['product_name']} to {shipment['store_name']} (Vendor: {vendor_name})."
        ),
        recipient_role="vendor,manager,admin",
    )
    return jsonify({"shipment": shipment, "alert": alert}), 201


@app.route("/api/shipments/<store_id>/<shipment_id>", methods=["PUT"])
@api_auth_required(["manager", "vendor", "admin"])
def api_shipments_update(store_id: str, shipment_id: str):
    user = get_current_user()
    shipment = cloud.get_shipment(store_id, shipment_id)
    if not shipment:
        return jsonify({"error": "Shipment not found."}), 404

    data = request.get_json(silent=True) or {}
    old_status = shipment.get("status", "Requested")
    new_status = str(data.get("status", old_status)).strip()

    if new_status not in SHIPMENT_STATUSES:
        return jsonify({"error": f"Invalid status. Allowed: {SHIPMENT_STATUSES}"}), 400

    for field in ("tracking_number", "carrier", "expected_date", "notes"):
        if field in data:
            shipment[field] = str(data[field]).strip()
    if "quantity" in data and old_status != "Delivered":
        try:
            q = int(data["quantity"])
            if q > 0:
                shipment["quantity"] = q
        except (TypeError, ValueError):
            return jsonify({"error": "Quantity must be an integer."}), 400

    shipment["status"] = new_status
    shipment["updated_at"] = utc_now_iso()
    cloud.save_shipment(shipment)

    alert = None
    updated_inventory = None

    if new_status != old_status:
        if new_status == "Delivered" and old_status != "Delivered":
            item = cloud.get_inventory_item(store_id, shipment["sku"])
            if item:
                item["quantity"] = int(item.get("quantity", 0)) + int(shipment["quantity"])
                item["last_restocked_at"] = utc_now_iso()
                item["updated_at"] = utc_now_iso()
                cloud.save_inventory_item(item)
                updated_inventory = enrich_inventory_item(item)
            alert = cloud.publish_sns_notification(
                event_type="SHIPMENT_DELIVERED",
                severity="success",
                store_id=store_id,
                store_name=shipment["store_name"],
                sku=shipment["sku"],
                product_name=shipment["product_name"],
                shipment_id=shipment_id,
                subject=f"[DELIVERED] {shipment_id} received at {shipment['store_name']}",
                message=(
                    f"Confirmed delivery by {user['name']}: +{shipment['quantity']} units of "
                    f"{shipment['product_name']} ({shipment['sku']}) added to store inventory."
                ),
                recipient_role="manager,vendor,admin",
            )
        elif new_status in ("Dispatched", "In Transit"):
            tracking = shipment.get("tracking_number") or "TBD"
            alert = cloud.publish_sns_notification(
                event_type="SHIPMENT_DISPATCHED",
                severity="info",
                store_id=store_id,
                store_name=shipment["store_name"],
                sku=shipment["sku"],
                product_name=shipment["product_name"],
                shipment_id=shipment_id,
                subject=f"[{new_status.upper()}] {shipment_id} -> {shipment['store_name']}",
                message=(
                    f"{shipment['vendor_name']} updated {shipment_id} ({shipment['quantity']}x "
                    f"{shipment['sku']}) to '{new_status}'. Carrier: {shipment.get('carrier')}, Tracking: {tracking}."
                ),
                recipient_role="manager,admin",
            )
        elif new_status == "Approved":
            alert = cloud.publish_sns_notification(
                event_type="SHIPMENT_REQUESTED",
                severity="info",
                store_id=store_id,
                store_name=shipment["store_name"],
                sku=shipment["sku"],
                product_name=shipment["product_name"],
                shipment_id=shipment_id,
                subject=f"[APPROVED] {shipment_id} accepted by {shipment['vendor_name']}",
                message=f"Vendor accepted shipment request {shipment_id} ({shipment['quantity']} units). Preparing dispatch.",
                recipient_role="manager,admin",
            )
        elif new_status == "Cancelled":
            alert = cloud.publish_sns_notification(
                event_type="SHIPMENT_REQUESTED",
                severity="warning",
                store_id=store_id,
                store_name=shipment["store_name"],
                sku=shipment["sku"],
                product_name=shipment["product_name"],
                shipment_id=shipment_id,
                subject=f"[CANCELLED] Shipment {shipment_id} cancelled",
                message=f"Shipment {shipment_id} was cancelled by {user['name']}.",
                recipient_role="manager,vendor,admin",
            )

    return jsonify({"shipment": shipment, "updated_inventory": updated_inventory, "alert": alert})


@app.route("/api/shipments/<store_id>/<shipment_id>", methods=["DELETE"])
@api_auth_required(["manager", "admin"])
def api_shipments_delete(store_id: str, shipment_id: str):
    shipment = cloud.get_shipment(store_id, shipment_id)
    if not shipment:
        return jsonify({"error": "Shipment not found."}), 404
    cloud.delete_shipment(store_id, shipment_id)
    return jsonify({"ok": True})


# ---------------------------------------------------------------------------
# API: Alerts & SNS Logs
# ---------------------------------------------------------------------------
@app.route("/api/alerts", methods=["GET"])
@api_auth_required(["manager", "vendor", "admin"])
def api_alerts_list():
    store_id = request.args.get("store_id", "").strip()
    severity = request.args.get("severity", "").strip().lower()
    event_type = request.args.get("event_type", "").strip().upper()
    limit = min(int(request.args.get("limit", 100)), 500)

    alerts = cloud.list_alerts()
    if store_id:
        alerts = [a for a in alerts if a.get("store_id") in (store_id, "ALL")]
    if severity and severity != "all":
        alerts = [a for a in alerts if a.get("severity", "").lower() == severity]
    if event_type and event_type != "ALL":
        alerts = [a for a in alerts if a.get("event_type", "").upper() == event_type]

    unack = sum(1 for a in alerts if not a.get("acknowledged"))
    return jsonify({"alerts": alerts[:limit], "total": len(alerts), "unacknowledged": unack})


@app.route("/api/alerts/<alert_id>/acknowledge", methods=["PATCH"])
@api_auth_required(["manager", "admin"])
def api_alerts_acknowledge(alert_id: str):
    updated = cloud.acknowledge_alert(alert_id)
    if not updated:
        return jsonify({"error": "Alert not found."}), 404
    return jsonify({"alert": updated})


@app.route("/api/alerts/test", methods=["POST"])
@api_auth_required(["admin"])
def api_alerts_test():
    user = get_current_user()
    data = request.get_json(silent=True) or {}
    msg = str(data.get("message", "Manual SNS connectivity verification from StyleLane Admin Console.")).strip()
    alert = cloud.publish_sns_notification(
        event_type="SYSTEM_TEST",
        severity="info",
        store_id="ALL",
        store_name="All Zara US Stores",
        subject="[TEST] StyleLane Cloud SNS Alert Verification",
        message=f"Triggered by {user['name']} ({user['email']}): {msg}",
        recipient_role="admin,manager,vendor",
    )
    return jsonify({"alert": alert}), 201


# ---------------------------------------------------------------------------
# API: Admin Overview, Users, Export & Local Demo Reset
# ---------------------------------------------------------------------------
@app.route("/api/admin/overview", methods=["GET"])
@api_auth_required(["admin"])
def api_admin_overview():
    inv = [enrich_inventory_item(i) for i in cloud.list_inventory()]
    shipments = cloud.list_shipments()
    alerts = cloud.list_alerts()
    orders = cloud.list_orders()
    users = cloud.list_users()

    by_store = []
    for st in ZARA_US_STORES:
        items = [i for i in inv if i["store_id"] == st["store_id"]]
        by_store.append(
            {
                "store_id": st["store_id"],
                "store_name": st["store_name"],
                "city": st["city"],
                "state": st["state"],
                "units": sum(i["quantity"] for i in items),
                "skus": len(items),
                "healthy": sum(1 for i in items if i["stock_status"] == "healthy"),
                "low": sum(1 for i in items if i["stock_status"] == "low"),
                "out": sum(1 for i in items if i["stock_status"] == "out"),
                "value": round(sum(i["inventory_value"] for i in items), 2),
            }
        )

    by_category: Dict[str, Dict[str, Any]] = {}
    for i in inv:
        cat = i.get("category", "Other")
        bucket = by_category.setdefault(cat, {"category": cat, "units": 0, "value": 0.0, "skus": 0})
        bucket["units"] += i["quantity"]
        bucket["value"] = round(bucket["value"] + i["inventory_value"], 2)
        bucket["skus"] += 1

    pipeline = {st: sum(1 for s in shipments if s.get("status") == st) for st in SHIPMENT_STATUSES}

    return jsonify(
        {
            "kpis": {
                "total_skus": len(inv),
                "unique_products": len({i["sku"] for i in inv}),
                "total_units": sum(i["quantity"] for i in inv),
                "inventory_value": round(sum(i["inventory_value"] for i in inv), 2),
                "low_stock_count": sum(1 for i in inv if i["stock_status"] == "low"),
                "out_of_stock_count": sum(1 for i in inv if i["stock_status"] == "out"),
                "active_shipments": sum(1 for s in shipments if s["status"] not in ("Delivered", "Cancelled")),
                "delivered_shipments": sum(1 for s in shipments if s["status"] == "Delivered"),
                "total_orders": len(orders),
                "order_revenue": round(sum(float(o.get("total_amount", 0)) for o in orders), 2),
                "alerts_total": len(alerts),
                "alerts_unacknowledged": sum(1 for a in alerts if not a.get("acknowledged")),
                "active_users": sum(1 for u in users if u.get("status") == "active"),
            },
            "by_store": by_store,
            "by_category": sorted(by_category.values(), key=lambda x: x["units"], reverse=True),
            "shipment_pipeline": pipeline,
            "recent_alerts": alerts[:8],
            "cloud_status": cloud.status(),
        }
    )


@app.route("/api/vendors", methods=["GET"])
@api_auth_required(["manager", "vendor", "admin"])
def api_vendors_list():
    vendors = [public_user(u) for u in cloud.list_users() if u.get("role") == "vendor"]
    return jsonify({"vendors": vendors})


@app.route("/api/admin/users", methods=["GET"])
@api_auth_required(["admin"])
def api_admin_users_list():
    users = [public_user(u) for u in cloud.list_users()]
    users.sort(key=lambda u: (u.get("role", ""), u.get("name", "")))
    return jsonify({"users": users})


@app.route("/api/admin/users", methods=["POST"])
@api_auth_required(["admin"])
def api_admin_users_create():
    data = request.get_json(silent=True) or {}
    name = str(data.get("name", "")).strip()
    email = str(data.get("email", "")).strip().lower()
    password = str(data.get("password", "StyleLane@123"))
    role = str(data.get("role", "customer")).strip().lower()

    if not name or "@" not in email:
        return jsonify({"error": "Valid name and email are required."}), 400
    if role not in ALLOWED_ROLES:
        return jsonify({"error": f"Role must be one of {sorted(ALLOWED_ROLES)}."}), 400
    if cloud.get_user_by_email(email):
        return jsonify({"error": "A user with this email already exists."}), 409

    store_id = str(data.get("store_id") or "").strip() or None
    if store_id and store_id not in STORE_MAP:
        store_id = None

    user = {
        "user_id": f"USR-{role[:3].upper()}-{uuid.uuid4().hex[:5].upper()}",
        "email": email,
        "name": name,
        "password_hash": generate_password_hash(password),
        "role": role,
        "store_id": store_id,
        "company": str(data.get("company", "")).strip() or None,
        "status": "active",
        "created_at": utc_now_iso(),
    }
    cloud.save_user(user)
    return jsonify({"user": public_user(user)}), 201


@app.route("/api/admin/users/<user_id>", methods=["PUT"])
@api_auth_required(["admin"])
def api_admin_users_update(user_id: str):
    target = cloud.get_user_by_id(user_id)
    if not target:
        return jsonify({"error": "User not found."}), 404
    data = request.get_json(silent=True) or {}
    if "name" in data and str(data["name"]).strip():
        target["name"] = str(data["name"]).strip()
    if "role" in data and str(data["role"]).lower() in ALLOWED_ROLES:
        target["role"] = str(data["role"]).lower()
    if "status" in data and data["status"] in ("active", "inactive"):
        target["status"] = data["status"]
    if "store_id" in data:
        sid = str(data["store_id"] or "").strip()
        target["store_id"] = sid if sid in STORE_MAP else None
    if "company" in data:
        target["company"] = str(data["company"] or "").strip() or None
    cloud.save_user(target)
    return jsonify({"user": public_user(target)})


@app.route("/api/admin/users/<user_id>", methods=["DELETE"])
@api_auth_required(["admin"])
def api_admin_users_delete(user_id: str):
    me = get_current_user()
    if me and me["user_id"] == user_id:
        return jsonify({"error": "You cannot delete your own active administrator account."}), 400
    if not cloud.get_user_by_id(user_id):
        return jsonify({"error": "User not found."}), 404
    cloud.delete_user(user_id)
    return jsonify({"ok": True})


@app.route("/api/admin/export/inventory.csv", methods=["GET"])
@api_auth_required(["admin", "manager"])
def api_export_inventory_csv():
    inv = [enrich_inventory_item(i) for i in cloud.list_inventory()]
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "Store ID",
            "Store Name",
            "City",
            "State",
            "SKU",
            "Product Name",
            "Category",
            "Color",
            "Size Range",
            "Quantity",
            "Reorder Threshold",
            "Stock Status",
            "Unit Price (USD)",
            "Inventory Value (USD)",
            "Vendor",
            "Last Restocked",
        ]
    )
    for i in inv:
        writer.writerow(
            [
                i["store_id"],
                i["store_name"],
                i["city"],
                i["state"],
                i["sku"],
                i["product_name"],
                i["category"],
                i["color"],
                i["size_range"],
                i["quantity"],
                i["reorder_threshold"],
                i["stock_status"].upper(),
                f"{i['unit_price']:.2f}",
                f"{i['inventory_value']:.2f}",
                i.get("vendor_name", ""),
                i.get("last_restocked_at", ""),
            ]
        )
    return Response(
        buf.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=stylelane_zara_us_inventory.csv"},
    )


@app.route("/api/admin/reset-demo", methods=["POST"])
@api_auth_required(["admin"])
def api_admin_reset_demo():
    if cloud.mode != "local":
        return jsonify({"error": "Demo reset is only allowed in Local Demo Mode."}), 403
    cloud.local_store.reset()
    return jsonify({"ok": True, "message": "Local demo dataset restored to Zara US default seed."})


# ---------------------------------------------------------------------------
# Application Entry Point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    host = os.getenv("HOST", "127.0.0.1")
    port = int(os.getenv("PORT", "5000"))
    debug = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    logger.info("Starting StyleLane on http://%s:%s (mode=%s)", host, port, cloud.mode)
    app.run(host=host, port=port, debug=debug)
