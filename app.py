"""
Travel Go — Unified Multi-Modal Travel Booking Platform
Single-file Flask backend integrating Amazon DynamoDB, Amazon SNS, AWS IAM
(via Boto3 default credential provider chain / EC2 instance profile), and a
full-featured persistent Local Demo Mode backed by instance/demo_data.json.
"""

from __future__ import annotations

import copy
import datetime as dt
import functools
import json
import logging
import os
import re
import secrets
import tempfile
import threading
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

from flask import (
    Flask,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    import boto3
    from boto3.dynamodb.conditions import Attr, Key
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:
    boto3 = None
    Key = Attr = None
    BotoCoreError = ClientError = NoCredentialsError = Exception
    BOTO3_AVAILABLE = False

# ---------------------------------------------------------------------------
# Logging & Configuration (Non-secret environment variables only)
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] travelgo: %(message)s",
)
logger = logging.getLogger("travelgo")

BASE_DIR = Path(__file__).resolve().parent
if os.environ.get("VERCEL") or os.environ.get("AWS_LAMBDA_FUNCTION_NAME"):
    INSTANCE_DIR = Path(tempfile.gettempdir()) / "travelgo_instance"
else:
    INSTANCE_DIR = BASE_DIR / "instance"
try:
    INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
except OSError:
    INSTANCE_DIR = Path(tempfile.gettempdir()) / "travelgo_instance"
    INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
DEMO_DATA_FILE = INSTANCE_DIR / "demo_data.json"

AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")
REQUESTED_MODE = os.environ.get("TRAVELGO_MODE", "demo").strip().lower()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()

TABLE_NAMES = {
    "users": os.environ.get("DYNAMODB_USERS_TABLE", "travelgo_users"),
    "listings": os.environ.get("DYNAMODB_LISTINGS_TABLE", "travelgo_listings"),
    "bookings": os.environ.get("DYNAMODB_BOOKINGS_TABLE", "travelgo_bookings"),
    "notifications": os.environ.get(
        "DYNAMODB_NOTIFICATIONS_TABLE", "travelgo_notifications"
    ),
}

app = Flask(
    __name__,
    template_folder=str(BASE_DIR / "templates"),
    static_folder=str(BASE_DIR / "static"),
)
app.secret_key = os.environ.get("FLASK_SECRET_KEY") or "travelgo-local-dev-session-key"
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    JSON_SORT_KEYS=False,
)

# Valid domain constants
VALID_MODES = ("flight", "train", "bus", "hotel")
VALID_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
VALID_PHONE_RE = re.compile(r"^[+\d][\d\s\-()]{6,18}$")

PROMO_CODES: dict[str, dict[str, Any]] = {
    "TRAVELGO10": {
        "code": "TRAVELGO10",
        "type": "percent",
        "value": 10,
        "max_discount": 1500,
        "min_amount": 1000,
        "description": "10% off up to ₹1,500 on any trip",
    },
    "FIRST500": {
        "code": "FIRST500",
        "type": "flat",
        "value": 500,
        "max_discount": 500,
        "min_amount": 2000,
        "description": "Flat ₹500 off on bookings above ₹2,000",
    },
    "WEEKEND15": {
        "code": "WEEKEND15",
        "type": "percent",
        "value": 15,
        "max_discount": 2200,
        "min_amount": 3500,
        "description": "15% off up to ₹2,200 on stays & flights",
    },
}

DESTINATIONS = [
    {
        "city": "Goa",
        "state": "Coastal Retreat",
        "tagline": "Palm-fringed coves, heritage quarters, and golden sunsets.",
        "image": "/static/images/dest-goa.jpg",
        "starting_price": 2190,
        "modes_available": ["flight", "train", "bus", "hotel"],
    },
    {
        "city": "Jaipur",
        "state": "Rajasthan",
        "tagline": "Terracotta palaces, quiet courtyards, and craft bazaars.",
        "image": "/static/images/dest-jaipur.jpg",
        "starting_price": 690,
        "modes_available": ["flight", "train", "bus", "hotel"],
    },
    {
        "city": "Kochi",
        "state": "Kerala Backwaters",
        "tagline": "Tranquil lagoons, wooden houseboats, and spice coasts.",
        "image": "/static/images/dest-kerala.jpg",
        "starting_price": 3250,
        "modes_available": ["flight", "train", "bus", "hotel"],
    },
    {
        "city": "Udaipur",
        "state": "Lake District",
        "tagline": "Marble lakefront suites framed by misty Aravalli hills.",
        "image": "/static/images/dest-udaipur.jpg",
        "starting_price": 1450,
        "modes_available": ["flight", "train", "bus", "hotel"],
    },
    {
        "city": "Shimla",
        "state": "Himachal Pradesh",
        "tagline": "Scenic cedar rail viaducts and cool mountain air.",
        "image": "/static/images/dest-shimla.jpg",
        "starting_price": 880,
        "modes_available": ["train", "bus", "hotel"],
    },
]

DEMO_LOCK = threading.RLock()


# ---------------------------------------------------------------------------
# Serialization Helpers
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def future_date_str(days_ahead: int) -> str:
    return (dt.date.today() + dt.timedelta(days=days_ahead)).isoformat()


def to_dynamo(value: Any) -> Any:
    """Convert Python floats recursively to Decimal for DynamoDB compatibility."""
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return Decimal(str(round(value, 2)))
    if isinstance(value, dict):
        return {k: to_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_dynamo(v) for v in value]
    return value


def from_dynamo(value: Any) -> Any:
    """Convert DynamoDB Decimals back to native int/float for JSON responses."""
    if isinstance(value, Decimal):
        if value % 1 == 0:
            return int(value)
        return float(value)
    if isinstance(value, dict):
        return {k: from_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_dynamo(v) for v in value]
    return value


def sanitize_user(user: dict[str, Any]) -> dict[str, Any]:
    """Never expose password hashes to clients."""
    return {k: v for k, v in user.items() if k != "password_hash"}


def generate_booking_id() -> str:
    token = secrets.token_hex(3).upper()
    date_part = dt.date.today().strftime("%y%m%d")
    return f"TG-{date_part}-{token}"


# ---------------------------------------------------------------------------
# Realistic Initial Seed Data (Domain-specific to Travel Go)
# ---------------------------------------------------------------------------
def build_seed_data() -> dict[str, Any]:
    demo_user_id = "usr-aarav-001"
    admin_user_id = "usr-admin-001"
    now = utc_now_iso()

    users = [
        {
            "user_id": demo_user_id,
            "full_name": "Aarav Mehta",
            "email": "aarav@travelgo.in",
            "password_hash": generate_password_hash("Travel@123"),
            "phone": "+91 98201 44512",
            "city": "Mumbai",
            "role": "user",
            "sns_subscribed": True,
            "created_at": now,
        },
        {
            "user_id": admin_user_id,
            "full_name": "Priya Nair",
            "email": "admin@travelgo.in",
            "password_hash": generate_password_hash("Admin@123"),
            "phone": "+91 98450 11200",
            "city": "Bengaluru",
            "role": "admin",
            "sns_subscribed": True,
            "created_at": now,
        },
    ]

    listings = [
        # ---- FLIGHTS ----
        {
            "listing_id": "FLT-101",
            "mode": "flight",
            "title": "IndiGo 6E-2041 · Non-stop",
            "operator": "IndiGo",
            "code": "6E-2041",
            "origin": "Mumbai",
            "destination": "Goa",
            "departure_time": "07:15",
            "arrival_time": "08:30",
            "duration": "1h 15m",
            "date": future_date_str(2),
            "price": 3890,
            "seats_available": 24,
            "total_seats": 36,
            "category": "Economy",
            "rating": 4.6,
            "reviews_count": 412,
            "stops": "Non-stop",
            "amenities": ["Cabin Bag 7kg", "Check-in 15kg", "Web Check-in", "Snack Purchase"],
            "image": "/static/images/dest-goa.jpg",
            "badge": "Most Popular",
            "cancellation_policy": "85% refund up to 24 hrs before departure",
            "location_detail": "BOM T2 → GOI Dabolim",
        },
        {
            "listing_id": "FLT-102",
            "mode": "flight",
            "title": "Air India AI-661 · Non-stop",
            "operator": "Air India",
            "code": "AI-661",
            "origin": "Delhi",
            "destination": "Mumbai",
            "departure_time": "09:40",
            "arrival_time": "11:55",
            "duration": "2h 15m",
            "date": future_date_str(2),
            "price": 5120,
            "seats_available": 20,
            "total_seats": 36,
            "category": "Economy Flex",
            "rating": 4.5,
            "reviews_count": 628,
            "stops": "Non-stop",
            "amenities": ["Hot Meal", "Check-in 20kg", "Priority Boarding", "Free Date Change"],
            "image": "/static/images/hero-coast.jpg",
            "badge": "Meal Included",
            "cancellation_policy": "90% refund up to 24 hrs before departure",
            "location_detail": "DEL T3 → BOM T2",
        },
        {
            "listing_id": "FLT-103",
            "mode": "flight",
            "title": "Vistara UK-842 · Non-stop",
            "operator": "Vistara",
            "code": "UK-842",
            "origin": "Bengaluru",
            "destination": "Kochi",
            "departure_time": "14:20",
            "arrival_time": "15:25",
            "duration": "1h 05m",
            "date": future_date_str(3),
            "price": 3250,
            "seats_available": 18,
            "total_seats": 30,
            "category": "Premium Economy",
            "rating": 4.8,
            "reviews_count": 295,
            "stops": "Non-stop",
            "amenities": ["Complimentary Meal", "Extra Legroom", "Check-in 20kg", "In-flight Wi-Fi"],
            "image": "/static/images/dest-kerala.jpg",
            "badge": "Top Rated",
            "cancellation_policy": "90% refund up to 24 hrs before departure",
            "location_detail": "BLR T2 → COK T1",
        },
        {
            "listing_id": "FLT-104",
            "mode": "flight",
            "title": "Akasa Air QP-1128 · Non-stop",
            "operator": "Akasa Air",
            "code": "QP-1128",
            "origin": "Delhi",
            "destination": "Jaipur",
            "departure_time": "18:05",
            "arrival_time": "19:00",
            "duration": "0h 55m",
            "date": future_date_str(4),
            "price": 2690,
            "seats_available": 26,
            "total_seats": 36,
            "category": "Economy",
            "rating": 4.4,
            "reviews_count": 188,
            "stops": "Non-stop",
            "amenities": ["USB Charging", "Cabin Bag 7kg", "Check-in 15kg", "Leather Seats"],
            "image": "/static/images/dest-jaipur.jpg",
            "badge": "Best Value",
            "cancellation_policy": "80% refund up to 24 hrs before departure",
            "location_detail": "DEL T2 → JAI T2",
        },
        {
            "listing_id": "FLT-105",
            "mode": "flight",
            "title": "IndiGo 6E-5312 · Non-stop",
            "operator": "IndiGo",
            "code": "6E-5312",
            "origin": "Mumbai",
            "destination": "Udaipur",
            "departure_time": "11:10",
            "arrival_time": "12:35",
            "duration": "1h 25m",
            "date": future_date_str(5),
            "price": 4380,
            "seats_available": 22,
            "total_seats": 36,
            "category": "Economy",
            "rating": 4.6,
            "reviews_count": 234,
            "stops": "Non-stop",
            "amenities": ["Cabin Bag 7kg", "Check-in 15kg", "Express Check-in"],
            "image": "/static/images/dest-udaipur.jpg",
            "badge": "Direct Flight",
            "cancellation_policy": "85% refund up to 24 hrs before departure",
            "location_detail": "BOM T1 → UDR Maharana Pratap",
        },
        {
            "listing_id": "FLT-106",
            "mode": "flight",
            "title": "Air India Express IX-472 · 1 Stop",
            "operator": "Air India Express",
            "code": "IX-472",
            "origin": "Hyderabad",
            "destination": "Goa",
            "departure_time": "16:30",
            "arrival_time": "19:45",
            "duration": "3h 15m",
            "date": future_date_str(3),
            "price": 2980,
            "seats_available": 19,
            "total_seats": 30,
            "category": "Saver",
            "rating": 4.2,
            "reviews_count": 146,
            "stops": "1 stop (BLR)",
            "amenities": ["Cabin Bag 7kg", "Check-in 15kg", "Digital Boarding"],
            "image": "/static/images/dest-goa.jpg",
            "badge": "Low Fare",
            "cancellation_policy": "75% refund up to 24 hrs before departure",
            "location_detail": "HYD RGIA → GOX Mopa",
        },
        # ---- TRAINS ----
        {
            "listing_id": "TRN-201",
            "mode": "train",
            "title": "Vande Bharat Express · Chair Car",
            "operator": "Indian Railways",
            "code": "22229",
            "origin": "Mumbai",
            "destination": "Goa",
            "departure_time": "05:25",
            "arrival_time": "13:10",
            "duration": "7h 45m",
            "date": future_date_str(2),
            "price": 1790,
            "seats_available": 28,
            "total_seats": 40,
            "category": "AC Chair Car (CC)",
            "rating": 4.8,
            "reviews_count": 780,
            "stops": "7 stops · Konkan Route",
            "amenities": ["Breakfast & Lunch", "Bio-Vacuum Toilets", "Rotating Seats", "Power Outlet"],
            "image": "/static/images/dest-shimla.jpg",
            "badge": "Fastest Train",
            "cancellation_policy": "85% refund up to 12 hrs before departure",
            "location_detail": "CSMT Mumbai → Madgaon (MAO)",
        },
        {
            "listing_id": "TRN-202",
            "mode": "train",
            "title": "Shatabdi Express · Executive",
            "operator": "Indian Railways",
            "code": "12015",
            "origin": "Delhi",
            "destination": "Jaipur",
            "departure_time": "06:10",
            "arrival_time": "10:40",
            "duration": "4h 30m",
            "date": future_date_str(2),
            "price": 980,
            "seats_available": 32,
            "total_seats": 40,
            "category": "AC Chair Car (CC)",
            "rating": 4.6,
            "reviews_count": 510,
            "stops": "5 stops",
            "amenities": ["Morning Tea & Breakfast", "Reading Light", "Bottled Water", "USB Socket"],
            "image": "/static/images/dest-jaipur.jpg",
            "badge": "Punctual",
            "cancellation_policy": "85% refund up to 12 hrs before departure",
            "location_detail": "New Delhi (NDLS) → Jaipur Jn (JP)",
        },
        {
            "listing_id": "TRN-203",
            "mode": "train",
            "title": "Kalka Shimla Himalayan Queen",
            "operator": "Indian Railways Heritage",
            "code": "52455",
            "origin": "Delhi",
            "destination": "Shimla",
            "departure_time": "07:40",
            "arrival_time": "17:20",
            "duration": "9h 40m",
            "date": future_date_str(4),
            "price": 880,
            "seats_available": 20,
            "total_seats": 32,
            "category": "Vistadome AC",
            "rating": 4.9,
            "reviews_count": 904,
            "stops": "12 scenic stops",
            "amenities": ["Panoramic Glass Roof", "Scenic Photo Halt", "Refreshments", "Guide Notes"],
            "image": "/static/images/dest-shimla.jpg",
            "badge": "Heritage Route",
            "cancellation_policy": "80% refund up to 24 hrs before departure",
            "location_detail": "Kalka Link → Shimla (SML)",
        },
        {
            "listing_id": "TRN-204",
            "mode": "train",
            "title": "Mewar Superfast Express · 2AC",
            "operator": "Indian Railways",
            "code": "12963",
            "origin": "Delhi",
            "destination": "Udaipur",
            "departure_time": "18:25",
            "arrival_time": "07:15",
            "duration": "12h 50m",
            "date": future_date_str(3),
            "price": 1450,
            "seats_available": 22,
            "total_seats": 36,
            "category": "AC 2-Tier (2A)",
            "rating": 4.5,
            "reviews_count": 340,
            "stops": "9 stops · Overnight",
            "amenities": ["Fresh Linen", "Curtained Berths", "Charging Point", "Pantry Car"],
            "image": "/static/images/dest-udaipur.jpg",
            "badge": "Overnight",
            "cancellation_policy": "85% refund up to 12 hrs before departure",
            "location_detail": "Hazrat Nizamuddin (NZM) → Udaipur City",
        },
        {
            "listing_id": "TRN-205",
            "mode": "train",
            "title": "Ernakulam Intercity · 3AC",
            "operator": "Indian Railways",
            "code": "12677",
            "origin": "Bengaluru",
            "destination": "Kochi",
            "departure_time": "06:10",
            "arrival_time": "16:55",
            "duration": "10h 45m",
            "date": future_date_str(5),
            "price": 1120,
            "seats_available": 26,
            "total_seats": 40,
            "category": "AC 3-Tier (3A)",
            "rating": 4.4,
            "reviews_count": 418,
            "stops": "11 stops",
            "amenities": ["Blanket & Pillow", "AC Coach", "E-Catering", "Luggage Rack"],
            "image": "/static/images/dest-kerala.jpg",
            "badge": "Day Scenic",
            "cancellation_policy": "80% refund up to 12 hrs before departure",
            "location_detail": "KSR Bengaluru (SBC) → Ernakulam (ERS)",
        },
        # ---- BUSES ----
        {
            "listing_id": "BUS-301",
            "mode": "bus",
            "title": "Zingbus Plus · Volvo Multi-Axle Sleeper",
            "operator": "Zingbus",
            "code": "ZB-904",
            "origin": "Mumbai",
            "destination": "Goa",
            "departure_time": "21:30",
            "arrival_time": "08:00",
            "duration": "10h 30m",
            "date": future_date_str(2),
            "price": 1290,
            "seats_available": 20,
            "total_seats": 30,
            "category": "AC Sleeper (2+1)",
            "rating": 4.7,
            "reviews_count": 356,
            "stops": "3 pickup · 2 drop",
            "amenities": ["Live GPS Tracking", "Blanket & Water", "USB-C Charging", "Washroom Halt"],
            "image": "/static/images/bus-highway.jpg",
            "badge": "Live Tracking",
            "cancellation_policy": "80% refund up to 6 hrs before departure",
            "location_detail": "Dadar East → Panaji KTC Stand",
        },
        {
            "listing_id": "BUS-302",
            "mode": "bus",
            "title": "NueGo Electric · Intercity Lounge Coach",
            "operator": "NueGo",
            "code": "NG-118",
            "origin": "Delhi",
            "destination": "Jaipur",
            "departure_time": "08:00",
            "arrival_time": "13:15",
            "duration": "5h 15m",
            "date": future_date_str(2),
            "price": 690,
            "seats_available": 25,
            "total_seats": 36,
            "category": "AC Seater EV",
            "rating": 4.6,
            "reviews_count": 482,
            "stops": "2 pickup · 2 drop",
            "amenities": ["Zero-Emission EV", "Lounge Access", "CCTV Safety", "On-time Guarantee"],
            "image": "/static/images/bus-highway.jpg",
            "badge": "Eco Coach",
            "cancellation_policy": "85% refund up to 4 hrs before departure",
            "location_detail": "Kashmere Gate Lounge → Sindhi Camp",
        },
        {
            "listing_id": "BUS-303",
            "mode": "bus",
            "title": "VRL Travels · Scania Semi-Sleeper",
            "operator": "VRL Travels",
            "code": "VRL-522",
            "origin": "Bengaluru",
            "destination": "Goa",
            "departure_time": "19:45",
            "arrival_time": "08:15",
            "duration": "12h 30m",
            "date": future_date_str(3),
            "price": 1490,
            "seats_available": 18,
            "total_seats": 30,
            "category": "AC Sleeper (2+1)",
            "rating": 4.5,
            "reviews_count": 291,
            "stops": "4 pickup · 3 drop",
            "amenities": ["Personal Curtains", "Reading Lamp", "SOS Button", "Water Bottle"],
            "image": "/static/images/bus-highway.jpg",
            "badge": "Overnight",
            "cancellation_policy": "75% refund up to 8 hrs before departure",
            "location_detail": "Madiwala → Calangute / Panaji",
        },
        {
            "listing_id": "BUS-304",
            "mode": "bus",
            "title": "RSRTC Volvo · Goldline Express",
            "operator": "RSRTC",
            "code": "RS-308",
            "origin": "Jaipur",
            "destination": "Udaipur",
            "departure_time": "09:30",
            "arrival_time": "16:40",
            "duration": "7h 10m",
            "date": future_date_str(4),
            "price": 940,
            "seats_available": 24,
            "total_seats": 36,
            "category": "AC Volvo Seater",
            "rating": 4.4,
            "reviews_count": 165,
            "stops": "3 highway halts",
            "amenities": ["Reclining Seats", "Luggage Tag", "Air Conditioning", "Water Bottle"],
            "image": "/static/images/dest-udaipur.jpg",
            "badge": "Scenic Highway",
            "cancellation_policy": "80% refund up to 6 hrs before departure",
            "location_detail": "Sindhi Camp → Udiapole Stand",
        },
        {
            "listing_id": "BUS-305",
            "mode": "bus",
            "title": "Orange Tours · Mercedes Benz Sleeper",
            "operator": "Orange Tours",
            "code": "OT-774",
            "origin": "Hyderabad",
            "destination": "Bengaluru",
            "departure_time": "22:00",
            "arrival_time": "06:45",
            "duration": "8h 45m",
            "date": future_date_str(3),
            "price": 1150,
            "seats_available": 21,
            "total_seats": 30,
            "category": "AC Sleeper (2+1)",
            "rating": 4.6,
            "reviews_count": 404,
            "stops": "4 pickup · 3 drop",
            "amenities": ["Live GPS", "Fresh Bedding", "Charging Port", "Restroom Break"],
            "image": "/static/images/bus-highway.jpg",
            "badge": "Verified Safe",
            "cancellation_policy": "80% refund up to 6 hrs before departure",
            "location_detail": "Gachibowli → Majestic / Silk Board",
        },
        # ---- HOTELS ----
        {
            "listing_id": "HTL-401",
            "mode": "hotel",
            "title": "Cavelossim Bay Resort & Villas",
            "operator": "Bayshore Hospitality",
            "code": "BYR-GOA",
            "origin": "Goa",
            "destination": "Goa",
            "departure_time": "14:00 Check-in",
            "arrival_time": "11:00 Check-out",
            "duration": "Per night",
            "date": future_date_str(2),
            "price": 5490,
            "seats_available": 14,
            "total_seats": 20,
            "category": "Boutique Resort",
            "rating": 4.8,
            "reviews_count": 318,
            "stops": "200m to South Goa Beach",
            "amenities": ["Infinity Pool", "Breakfast Included", "Private Balcony", "High-speed Wi-Fi", "Spa"],
            "image": "/static/images/dest-goa.jpg",
            "badge": "Beachfront",
            "cancellation_policy": "Free cancellation (95% refund) up to 24 hrs before check-in",
            "location_detail": "Cavelossim Beach Road, South Goa",
            "room_types": [
                {"name": "Garden Verandah Room", "delta": 0},
                {"name": "Sea View Suite", "delta": 2200},
                {"name": "Private Plunge Villa", "delta": 4800},
            ],
        },
        {
            "listing_id": "HTL-402",
            "mode": "hotel",
            "title": "Haveli Bagh Courtyard Heritage",
            "operator": "Rajputana Stays",
            "code": "RBH-JAI",
            "origin": "Jaipur",
            "destination": "Jaipur",
            "departure_time": "14:00 Check-in",
            "arrival_time": "11:00 Check-out",
            "duration": "Per night",
            "date": future_date_str(2),
            "price": 4290,
            "seats_available": 12,
            "total_seats": 18,
            "category": "Heritage Hotel",
            "rating": 4.9,
            "reviews_count": 244,
            "stops": "Old Pink City Quarter",
            "amenities": ["Courtyard Pool", "Rooftop Dining", "Airport Shuttle", "Wi-Fi", "Cultural Evening"],
            "image": "/static/images/dest-jaipur.jpg",
            "badge": "Heritage Pick",
            "cancellation_policy": "Free cancellation (95% refund) up to 24 hrs before check-in",
            "location_detail": "Bani Park, Jaipur, Rajasthan",
            "room_types": [
                {"name": "Courtyard Classic", "delta": 0},
                {"name": "Jharokha Deluxe Suite", "delta": 1800},
                {"name": "Royal Terrace Haveli", "delta": 3500},
            ],
        },
        {
            "listing_id": "HTL-403",
            "mode": "hotel",
            "title": "Alleppey Lagoon Sanctuary",
            "operator": "Malabar Escapes",
            "code": "MLS-COK",
            "origin": "Kochi",
            "destination": "Kochi",
            "departure_time": "13:00 Check-in",
            "arrival_time": "11:00 Check-out",
            "duration": "Per night",
            "date": future_date_str(3),
            "price": 6190,
            "seats_available": 10,
            "total_seats": 14,
            "category": "Waterfront Retreat",
            "rating": 4.9,
            "reviews_count": 189,
            "stops": "Backwater Ferry Access",
            "amenities": ["Sunset Boat Ride", "Ayurvedic Spa", "Breakfast & Dinner", "Lagoon Deck", "Wi-Fi"],
            "image": "/static/images/dest-kerala.jpg",
            "badge": "Editor's Choice",
            "cancellation_policy": "Free cancellation (90% refund) up to 24 hrs before check-in",
            "location_detail": "Mararikulam / Fort Kochi Belt, Kerala",
            "room_types": [
                {"name": "Palm Canopy Cottage", "delta": 0},
                {"name": "Waterfront Pool Villa", "delta": 3200},
            ],
        },
        {
            "listing_id": "HTL-404",
            "mode": "hotel",
            "title": "Pichola Terrace & Spa",
            "operator": "Aravalli Collection",
            "code": "ARC-UDR",
            "origin": "Udaipur",
            "destination": "Udaipur",
            "departure_time": "14:00 Check-in",
            "arrival_time": "11:30 Check-out",
            "duration": "Per night",
            "date": future_date_str(5),
            "price": 6850,
            "seats_available": 9,
            "total_seats": 15,
            "category": "Luxury Resort",
            "rating": 4.8,
            "reviews_count": 276,
            "stops": "Overlooking Lake Pichola",
            "amenities": ["Infinity Pool", "Lakeview Terrace", "Breakfast Included", "Valet Parking", "Spa"],
            "image": "/static/images/hotel-resort.jpg",
            "badge": "Infinity Pool",
            "cancellation_policy": "Free cancellation (95% refund) up to 48 hrs before check-in",
            "location_detail": "Hanuman Ghat, Lake Pichola, Udaipur",
            "room_types": [
                {"name": "Aravalli Hill View", "delta": 0},
                {"name": "Lake Pichola Suite", "delta": 2600},
                {"name": "Panorama Terrace Suite", "delta": 5200},
            ],
        },
        {
            "listing_id": "HTL-405",
            "mode": "hotel",
            "title": "Cedar Ridge Mountain Lodge",
            "operator": "Himalayan Timber Stays",
            "code": "HTS-SML",
            "origin": "Shimla",
            "destination": "Shimla",
            "departure_time": "14:00 Check-in",
            "arrival_time": "11:00 Check-out",
            "duration": "Per night",
            "date": future_date_str(4),
            "price": 3950,
            "seats_available": 15,
            "total_seats": 20,
            "category": "Mountain Lodge",
            "rating": 4.7,
            "reviews_count": 212,
            "stops": "Mashobra Pine Forest",
            "amenities": ["Heated Rooms", "Fireplace Lounge", "Breakfast Included", "Mountain View", "Wi-Fi"],
            "image": "/static/images/dest-shimla.jpg",
            "badge": "Valley View",
            "cancellation_policy": "Free cancellation (90% refund) up to 24 hrs before check-in",
            "location_detail": "Mashobra Ridge, Shimla, HP",
            "room_types": [
                {"name": "Pine Attic Room", "delta": 0},
                {"name": "Cedar Balcony Suite", "delta": 1400},
            ],
        },
        {
            "listing_id": "HTL-406",
            "mode": "hotel",
            "title": "The Marine Promenade Hotel",
            "operator": "Westcoast Hotels",
            "code": "WCH-BOM",
            "origin": "Mumbai",
            "destination": "Mumbai",
            "departure_time": "14:00 Check-in",
            "arrival_time": "12:00 Check-out",
            "duration": "Per night",
            "date": future_date_str(2),
            "price": 5890,
            "seats_available": 16,
            "total_seats": 24,
            "category": "Business Luxury",
            "rating": 4.6,
            "reviews_count": 502,
            "stops": "South Mumbai Seafront",
            "amenities": ["Sea View Gym", "Breakfast Buffet", "Business Lounge", "Express Laundry", "Wi-Fi"],
            "image": "/static/images/hotel-resort.jpg",
            "badge": "City Icon",
            "cancellation_policy": "Free cancellation (95% refund) up to 24 hrs before check-in",
            "location_detail": "Nariman Point, Mumbai",
            "room_types": [
                {"name": "City Executive Room", "delta": 0},
                {"name": "Arabian Sea Corner Suite", "delta": 2900},
            ],
        },
    ]

    sample_booking_1 = {
        "booking_id": "TG-261220-A4F8B1",
        "user_id": demo_user_id,
        "user_email": "aarav@travelgo.in",
        "listing_id": "FLT-101",
        "mode": "flight",
        "title": "IndiGo 6E-2041 · Non-stop",
        "operator": "IndiGo",
        "code": "6E-2041",
        "origin": "Mumbai",
        "destination": "Goa",
        "travel_date": future_date_str(2),
        "check_out_date": "",
        "departure_time": "07:15",
        "arrival_time": "08:30",
        "passengers": 1,
        "passenger_details": [
            {"name": "Aarav Mehta", "age": 29, "gender": "Male", "seat": "2A"}
        ],
        "selected_seats": ["2A"],
        "room_type": "Economy",
        "contact_phone": "+91 98201 44512",
        "base_fare": 3890,
        "taxes": 467,
        "discount": 389,
        "promo_code": "TRAVELGO10",
        "total_amount": 3968,
        "refund_amount": 0,
        "status": "CONFIRMED",
        "special_request": "Window seat preferred",
        "created_at": now,
        "updated_at": now,
        "cancelled_at": "",
    }

    sample_booking_2 = {
        "booking_id": "TG-261220-C7D92E",
        "user_id": demo_user_id,
        "user_email": "aarav@travelgo.in",
        "listing_id": "HTL-401",
        "mode": "hotel",
        "title": "Cavelossim Bay Resort & Villas",
        "operator": "Bayshore Hospitality",
        "code": "BYR-GOA",
        "origin": "Goa",
        "destination": "Goa",
        "travel_date": future_date_str(2),
        "check_out_date": future_date_str(4),
        "departure_time": "14:00 Check-in",
        "arrival_time": "11:00 Check-out",
        "passengers": 2,
        "passenger_details": [
            {"name": "Aarav Mehta", "age": 29, "gender": "Male", "seat": "Room 1"},
            {"name": "Nisha Mehta", "age": 27, "gender": "Female", "seat": "Room 1"},
        ],
        "selected_seats": ["Sea View Suite"],
        "room_type": "Sea View Suite",
        "contact_phone": "+91 98201 44512",
        "base_fare": 15380,
        "taxes": 1846,
        "discount": 0,
        "promo_code": "",
        "total_amount": 17226,
        "refund_amount": 0,
        "status": "CONFIRMED",
        "special_request": "Early check-in if available",
        "created_at": now,
        "updated_at": now,
        "cancelled_at": "",
    }

    notifications = [
        {
            "notification_id": "notif-seed-001",
            "user_id": demo_user_id,
            "recipient_email": "aarav@travelgo.in",
            "booking_id": sample_booking_1["booking_id"],
            "event_type": "BOOKING_CONFIRMED",
            "subject": "Booking Confirmed: IndiGo 6E-2041 (Mumbai → Goa)",
            "message": (
                f"Your flight booking {sample_booking_1['booking_id']} on IndiGo 6E-2041 "
                f"(Mumbai → Goa, {sample_booking_1['travel_date']} at 07:15) is confirmed. "
                "Seat: 2A. Total paid: ₹3,968."
            ),
            "channel": "LOCAL_SNS_SIM",
            "sns_message_id": "sim-sns-8b9f12c4-101a",
            "status": "SIMULATED",
            "is_read": False,
            "created_at": now,
        },
        {
            "notification_id": "notif-seed-002",
            "user_id": demo_user_id,
            "recipient_email": "aarav@travelgo.in",
            "booking_id": sample_booking_2["booking_id"],
            "event_type": "BOOKING_CONFIRMED",
            "subject": "Stay Confirmed: Cavelossim Bay Resort & Villas",
            "message": (
                f"Your hotel reservation {sample_booking_2['booking_id']} at Cavelossim Bay Resort & Villas "
                f"(Sea View Suite, check-in {sample_booking_2['travel_date']}) is confirmed. "
                "Total paid: ₹17,226."
            ),
            "channel": "LOCAL_SNS_SIM",
            "sns_message_id": "sim-sns-4e2c77d1-202b",
            "status": "SIMULATED",
            "is_read": False,
            "created_at": now,
        },
    ]

    return {
        "meta": {
            "app": "Travel Go",
            "schema_version": 1,
            "seeded_at": now,
        },
        "users": users,
        "listings": listings,
        "bookings": [sample_booking_1, sample_booking_2],
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Cloud & Storage Manager (Cleanly separates AWS Mode vs Local Demo Mode)
# ---------------------------------------------------------------------------
class TravelGoStorage:
    def __init__(self) -> None:
        self.mode: str = "demo"
        self.aws_status_detail: str = "Running in Local Demo Mode (instance/demo_data.json)."
        self.sns_client = None
        self.dynamodb = None
        self.tables: dict[str, Any] = {}
        self.iam_identity: str | None = None
        self._init_backend()

    def _init_backend(self) -> None:
        # Ensure local demo store exists whenever needed or fallback occurs
        self._ensure_demo_file()

        if REQUESTED_MODE == "demo":
            self.mode = "demo"
            self.aws_status_detail = (
                "Local Demo Mode active (TRAVELGO_MODE=demo). "
                "Data persists in instance/demo_data.json and SNS alerts are simulated."
            )
            return

        if not BOTO3_AVAILABLE:
            self.mode = "demo"
            self.aws_status_detail = (
                "Boto3 not installed; automatically fell back to Local Demo Mode."
            )
            return

        # Attempt AWS initialization using Boto3's default credential provider chain
        # (IAM Role / EC2 Instance Profile — never hardcoded keys)
        try:
            session_obj = boto3.Session(region_name=AWS_REGION)
            sts = session_obj.client("sts")
            identity = sts.get_caller_identity()
            self.iam_identity = identity.get("Arn", "IAM Principal Verified")

            dynamodb = session_obj.resource("dynamodb")
            tables = {
                name: dynamodb.Table(table_name)
                for name, table_name in TABLE_NAMES.items()
            }
            # Verify table accessibility via DescribeTable (lightweight IAM check)
            for name, table in tables.items():
                table.load()

            self.dynamodb = dynamodb
            self.tables = tables
            self.sns_client = session_obj.client("sns")
            self.mode = "aws"
            self.aws_status_detail = (
                f"Connected to Amazon DynamoDB & SNS in {AWS_REGION} via IAM credential chain."
            )
            logger.info("Travel Go started in AWS mode (%s).", AWS_REGION)
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            if REQUESTED_MODE == "aws":
                logger.warning(
                    "TRAVELGO_MODE=aws requested, but AWS initialization failed (%s). "
                    "Falling back to Local Demo Mode so the app remains operational.",
                    exc,
                )
            else:
                logger.info(
                    "AWS credentials/tables unavailable in auto mode (%s); using Local Demo Mode.",
                    exc,
                )
            self.mode = "demo"
            self.aws_status_detail = (
                "AWS IAM/DynamoDB unavailable in current environment; "
                "operating safely in persistent Local Demo Mode."
            )

    def _ensure_demo_file(self) -> None:
        with DEMO_LOCK:
            if not DEMO_DATA_FILE.exists():
                seed = build_seed_data()
                self._write_demo_data(seed)
                logger.info("Seeded Local Demo Mode store at %s", DEMO_DATA_FILE)

    def _read_demo_data(self) -> dict[str, Any]:
        with DEMO_LOCK:
            if not DEMO_DATA_FILE.exists():
                seed = build_seed_data()
                self._write_demo_data(seed)
                return seed
            try:
                with DEMO_DATA_FILE.open("r", encoding="utf-8") as fh:
                    return json.load(fh)
            except (json.JSONDecodeError, OSError) as exc:
                logger.error("Corrupted demo_data.json (%s); re-seeding safely.", exc)
                seed = build_seed_data()
                self._write_demo_data(seed)
                return seed

    def _write_demo_data(self, data: dict[str, Any]) -> None:
        with DEMO_LOCK:
            fd, tmp_path = tempfile.mkstemp(
                dir=str(INSTANCE_DIR), prefix="demo_data_", suffix=".tmp"
            )
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    json.dump(data, fh, indent=2, ensure_ascii=False)
                os.replace(tmp_path, DEMO_DATA_FILE)
            except Exception:
                if os.path.exists(tmp_path):
                    os.unlink(tmp_path)
                raise

    # ---- Status ----
    def status_summary(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "mode_label": "AWS Connected" if self.mode == "aws" else "Local Demo Mode",
            "region": AWS_REGION,
            "tables": TABLE_NAMES,
            "sns_topic_configured": bool(SNS_TOPIC_ARN),
            "sns_topic_arn": SNS_TOPIC_ARN or "Not configured (local SNS simulation active)",
            "iam_auth": "Default Credential Chain / EC2 IAM Instance Profile",
            "iam_verified": bool(self.iam_identity),
            "storage_backend": (
                "Amazon DynamoDB" if self.mode == "aws" else "instance/demo_data.json"
            ),
            "notification_backend": (
                "Amazon SNS" if (self.mode == "aws" and SNS_TOPIC_ARN) else "Local SNS Simulator"
            ),
            "detail": self.aws_status_detail,
        }

    # ---- Users ----
    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        norm = email.strip().lower()
        if self.mode == "aws":
            try:
                resp = self.tables["users"].query(
                    IndexName="email-index",
                    KeyConditionExpression=Key("email").eq(norm),
                )
                items = resp.get("Items", [])
                return from_dynamo(items[0]) if items else None
            except ClientError:
                resp = self.tables["users"].scan(
                    FilterExpression=Attr("email").eq(norm)
                )
                items = resp.get("Items", [])
                return from_dynamo(items[0]) if items else None

        data = self._read_demo_data()
        return next(
            (copy.deepcopy(u) for u in data["users"] if u["email"].lower() == norm),
            None,
        )

    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        if self.mode == "aws":
            resp = self.tables["users"].get_item(Key={"user_id": user_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None

        data = self._read_demo_data()
        return next(
            (copy.deepcopy(u) for u in data["users"] if u["user_id"] == user_id),
            None,
        )

    def list_users(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            resp = self.tables["users"].scan()
            return [from_dynamo(u) for u in resp.get("Items", [])]
        return copy.deepcopy(self._read_demo_data()["users"])

    def create_user(self, user: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "aws":
            self.tables["users"].put_item(
                Item=to_dynamo(user),
                ConditionExpression="attribute_not_exists(user_id)",
            )
            return user
        with DEMO_LOCK:
            data = self._read_demo_data()
            data["users"].append(copy.deepcopy(user))
            self._write_demo_data(data)
        return user

    def update_user(self, user_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        allowed = {"full_name", "phone", "city", "sns_subscribed"}
        clean = {k: v for k, v in updates.items() if k in allowed}
        if not clean:
            return self.get_user_by_id(user_id)

        if self.mode == "aws":
            expr_parts = []
            expr_names = {}
            expr_values = {}
            for idx, (key, val) in enumerate(clean.items()):
                nk = f"#k{idx}"
                vk = f":v{idx}"
                expr_parts.append(f"{nk} = {vk}")
                expr_names[nk] = key
                expr_values[vk] = to_dynamo(val)
            resp = self.tables["users"].update_item(
                Key={"user_id": user_id},
                UpdateExpression="SET " + ", ".join(expr_parts),
                ExpressionAttributeNames=expr_names,
                ExpressionAttributeValues=expr_values,
                ReturnValues="ALL_NEW",
            )
            return from_dynamo(resp.get("Attributes"))

        with DEMO_LOCK:
            data = self._read_demo_data()
            for u in data["users"]:
                if u["user_id"] == user_id:
                    u.update(clean)
                    self._write_demo_data(data)
                    return copy.deepcopy(u)
        return None

    # ---- Listings ----
    def list_listings(self, mode: str | None = None) -> list[dict[str, Any]]:
        if self.mode == "aws":
            if mode and mode in VALID_MODES:
                try:
                    resp = self.tables["listings"].query(
                        IndexName="mode-index",
                        KeyConditionExpression=Key("mode").eq(mode),
                    )
                    return [from_dynamo(i) for i in resp.get("Items", [])]
                except ClientError:
                    resp = self.tables["listings"].scan(
                        FilterExpression=Attr("mode").eq(mode)
                    )
                    return [from_dynamo(i) for i in resp.get("Items", [])]
            resp = self.tables["listings"].scan()
            return [from_dynamo(i) for i in resp.get("Items", [])]

        data = self._read_demo_data()
        items = data["listings"]
        if mode and mode in VALID_MODES:
            items = [i for i in items if i["mode"] == mode]
        return copy.deepcopy(items)

    def get_listing(self, listing_id: str) -> dict[str, Any] | None:
        if self.mode == "aws":
            resp = self.tables["listings"].get_item(Key={"listing_id": listing_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None

        data = self._read_demo_data()
        return next(
            (copy.deepcopy(i) for i in data["listings"] if i["listing_id"] == listing_id),
            None,
        )

    def create_listing(self, listing: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "aws":
            self.tables["listings"].put_item(Item=to_dynamo(listing))
            return listing
        with DEMO_LOCK:
            data = self._read_demo_data()
            data["listings"].insert(0, copy.deepcopy(listing))
            self._write_demo_data(data)
        return listing

    def update_listing(
        self, listing_id: str, updates: dict[str, Any]
    ) -> dict[str, Any] | None:
        if self.mode == "aws":
            existing = self.get_listing(listing_id)
            if not existing:
                return None
            existing.update(updates)
            self.tables["listings"].put_item(Item=to_dynamo(existing))
            return existing
        with DEMO_LOCK:
            data = self._read_demo_data()
            for item in data["listings"]:
                if item["listing_id"] == listing_id:
                    item.update(updates)
                    self._write_demo_data(data)
                    return copy.deepcopy(item)
        return None

    def delete_listing(self, listing_id: str) -> bool:
        if self.mode == "aws":
            existing = self.get_listing(listing_id)
            if not existing:
                return False
            self.tables["listings"].delete_item(Key={"listing_id": listing_id})
            return True
        with DEMO_LOCK:
            data = self._read_demo_data()
            before = len(data["listings"])
            data["listings"] = [
                i for i in data["listings"] if i["listing_id"] != listing_id
            ]
            if len(data["listings"]) == before:
                return False
            self._write_demo_data(data)
            return True

    def adjust_listing_inventory(self, listing_id: str, delta: int) -> bool:
        """Decrement (negative delta) or restore (positive delta) seats/rooms."""
        if self.mode == "aws":
            try:
                if delta < 0:
                    needed = abs(delta)
                    self.tables["listings"].update_item(
                        Key={"listing_id": listing_id},
                        UpdateExpression="SET seats_available = seats_available - :d",
                        ConditionExpression="seats_available >= :d",
                        ExpressionAttributeValues={":d": needed},
                    )
                else:
                    self.tables["listings"].update_item(
                        Key={"listing_id": listing_id},
                        UpdateExpression="SET seats_available = seats_available + :d",
                        ExpressionAttributeValues={":d": delta},
                    )
                return True
            except ClientError:
                return False

        with DEMO_LOCK:
            data = self._read_demo_data()
            for item in data["listings"]:
                if item["listing_id"] == listing_id:
                    new_val = int(item.get("seats_available", 0)) + delta
                    if new_val < 0:
                        return False
                    total = int(item.get("total_seats", max(new_val, 1)))
                    item["seats_available"] = min(new_val, total)
                    self._write_demo_data(data)
                    return True
        return False

    # ---- Bookings ----
    def list_bookings(self, user_id: str | None = None) -> list[dict[str, Any]]:
        if self.mode == "aws":
            if user_id:
                resp = self.tables["bookings"].query(
                    KeyConditionExpression=Key("user_id").eq(user_id)
                )
                items = [from_dynamo(b) for b in resp.get("Items", [])]
            else:
                resp = self.tables["bookings"].scan()
                items = [from_dynamo(b) for b in resp.get("Items", [])]
            items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
            return items

        data = self._read_demo_data()
        items = data["bookings"]
        if user_id:
            items = [b for b in items if b["user_id"] == user_id]
        items = sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)
        return copy.deepcopy(items)

    def get_booking(
        self, booking_id: str, user_id: str | None = None
    ) -> dict[str, Any] | None:
        if self.mode == "aws":
            if user_id:
                resp = self.tables["bookings"].get_item(
                    Key={"user_id": user_id, "booking_id": booking_id}
                )
                item = resp.get("Item")
                return from_dynamo(item) if item else None
            try:
                resp = self.tables["bookings"].query(
                    IndexName="booking-id-index",
                    KeyConditionExpression=Key("booking_id").eq(booking_id),
                )
                items = resp.get("Items", [])
                return from_dynamo(items[0]) if items else None
            except ClientError:
                resp = self.tables["bookings"].scan(
                    FilterExpression=Attr("booking_id").eq(booking_id)
                )
                items = resp.get("Items", [])
                return from_dynamo(items[0]) if items else None

        data = self._read_demo_data()
        for b in data["bookings"]:
            if b["booking_id"] == booking_id and (not user_id or b["user_id"] == user_id):
                return copy.deepcopy(b)
        return None

    def get_booked_seats(self, listing_id: str, travel_date: str) -> list[str]:
        all_bookings = self.list_bookings()
        taken: list[str] = []
        for b in all_bookings:
            if (
                b.get("listing_id") == listing_id
                and b.get("travel_date") == travel_date
                and b.get("status") == "CONFIRMED"
            ):
                taken.extend(b.get("selected_seats", []))
        return taken

    def create_booking(self, booking: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "aws":
            self.tables["bookings"].put_item(Item=to_dynamo(booking))
            return booking
        with DEMO_LOCK:
            data = self._read_demo_data()
            data["bookings"].insert(0, copy.deepcopy(booking))
            self._write_demo_data(data)
        return booking

    def update_booking(
        self, user_id: str, booking_id: str, updates: dict[str, Any]
    ) -> dict[str, Any] | None:
        if self.mode == "aws":
            existing = self.get_booking(booking_id, user_id=user_id)
            if not existing:
                return None
            existing.update(updates)
            self.tables["bookings"].put_item(Item=to_dynamo(existing))
            return existing
        with DEMO_LOCK:
            data = self._read_demo_data()
            for b in data["bookings"]:
                if b["booking_id"] == booking_id and b["user_id"] == user_id:
                    b.update(updates)
                    self._write_demo_data(data)
                    return copy.deepcopy(b)
        return None

    def delete_booking(self, user_id: str, booking_id: str) -> bool:
        if self.mode == "aws":
            self.tables["bookings"].delete_item(
                Key={"user_id": user_id, "booking_id": booking_id}
            )
            return True
        with DEMO_LOCK:
            data = self._read_demo_data()
            before = len(data["bookings"])
            data["bookings"] = [
                b
                for b in data["bookings"]
                if not (b["booking_id"] == booking_id and b["user_id"] == user_id)
            ]
            if len(data["bookings"]) == before:
                return False
            self._write_demo_data(data)
            return True

    # ---- Notifications (Amazon SNS + Persistent Audit Log) ----
    def send_notification(
        self,
        *,
        user_id: str,
        recipient_email: str,
        event_type: str,
        subject: str,
        message: str,
        booking_id: str = "",
        sns_enabled_for_user: bool = True,
    ) -> dict[str, Any]:
        notif_id = f"notif-{uuid.uuid4().hex[:12]}"
        channel = "LOCAL_SNS_SIM"
        status = "SIMULATED"
        sns_msg_id = f"sim-sns-{uuid.uuid4().hex[:16]}"

        if self.mode == "aws" and self.sns_client and SNS_TOPIC_ARN and sns_enabled_for_user:
            try:
                resp = self.sns_client.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:99],
                    Message=(
                        f"{message}\n\n"
                        f"Recipient: {recipient_email}\n"
                        f"Event: {event_type}\n"
                        f"Booking Ref: {booking_id or 'N/A'}\n"
                        "— Travel Go Cloud Alerts (Amazon SNS)"
                    ),
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "recipient_email": {
                            "DataType": "String",
                            "StringValue": recipient_email,
                        },
                    },
                )
                sns_msg_id = resp.get("MessageId", sns_msg_id)
                channel = "SNS_EMAIL"
                status = "SENT"
                logger.info(
                    "SNS published event=%s message_id=%s recipient=%s",
                    event_type,
                    sns_msg_id,
                    recipient_email,
                )
            except (ClientError, BotoCoreError) as exc:
                logger.error("SNS publish failed (%s); logging locally.", exc)
                channel = "SNS_EMAIL"
                status = "FAILED"
                sns_msg_id = "failed"
        else:
            logger.info(
                "[SNS SIMULATED] event=%s to=%s subject=%r msg=%r",
                event_type,
                recipient_email,
                subject,
                message,
            )

        record = {
            "notification_id": notif_id,
            "user_id": user_id,
            "recipient_email": recipient_email,
            "booking_id": booking_id,
            "event_type": event_type,
            "subject": subject,
            "message": message,
            "channel": channel,
            "sns_message_id": sns_msg_id,
            "status": status,
            "is_read": False,
            "created_at": utc_now_iso(),
        }

        if self.mode == "aws":
            try:
                self.tables["notifications"].put_item(Item=to_dynamo(record))
            except ClientError as exc:
                logger.error("Could not persist notification in DynamoDB: %s", exc)
        else:
            with DEMO_LOCK:
                data = self._read_demo_data()
                data["notifications"].insert(0, copy.deepcopy(record))
                self._write_demo_data(data)

        return record

    def list_notifications(self, user_id: str | None = None) -> list[dict[str, Any]]:
        if self.mode == "aws":
            if user_id:
                resp = self.tables["notifications"].query(
                    KeyConditionExpression=Key("user_id").eq(user_id)
                )
                items = [from_dynamo(n) for n in resp.get("Items", [])]
            else:
                resp = self.tables["notifications"].scan()
                items = [from_dynamo(n) for n in resp.get("Items", [])]
            items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
            return items

        data = self._read_demo_data()
        items = data["notifications"]
        if user_id:
            items = [n for n in items if n["user_id"] == user_id]
        items = sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)
        return copy.deepcopy(items)

    def mark_notification_read(self, user_id: str, notification_id: str) -> bool:
        if self.mode == "aws":
            try:
                self.tables["notifications"].update_item(
                    Key={"user_id": user_id, "notification_id": notification_id},
                    UpdateExpression="SET is_read = :r",
                    ExpressionAttributeValues={":r": True},
                )
                return True
            except ClientError:
                return False
        with DEMO_LOCK:
            data = self._read_demo_data()
            for n in data["notifications"]:
                if n["notification_id"] == notification_id and n["user_id"] == user_id:
                    n["is_read"] = True
                    self._write_demo_data(data)
                    return True
        return False

    def mark_all_notifications_read(self, user_id: str) -> int:
        count = 0
        if self.mode == "aws":
            items = self.list_notifications(user_id=user_id)
            for item in items:
                if not item.get("is_read"):
                    self.mark_notification_read(user_id, item["notification_id"])
                    count += 1
            return count
        with DEMO_LOCK:
            data = self._read_demo_data()
            for n in data["notifications"]:
                if n["user_id"] == user_id and not n.get("is_read"):
                    n["is_read"] = True
                    count += 1
            if count:
                self._write_demo_data(data)
        return count


storage = TravelGoStorage()


# ---------------------------------------------------------------------------
# Auth & Helper Decorators
# ---------------------------------------------------------------------------
def get_current_user() -> dict[str, Any] | None:
    uid = session.get("user_id")
    if not uid:
        return None
    user = storage.get_user_by_id(uid)
    if not user:
        session.clear()
        return None
    return user


def login_required(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            return jsonify({"error": "Authentication required. Please sign in."}), 401
        return fn(*args, **kwargs)

    return wrapper


def admin_required(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            return jsonify({"error": "Authentication required."}), 401
        if user.get("role") != "admin":
            return jsonify({"error": "Administrator access required."}), 403
        return fn(*args, **kwargs)

    return wrapper


@app.context_processor
def inject_globals() -> dict[str, Any]:
    user = get_current_user()
    unread_count = 0
    if user:
        notifs = storage.list_notifications(user_id=user["user_id"])
        unread_count = sum(1 for n in notifs if not n.get("is_read"))
    return {
        "current_user": sanitize_user(user) if user else None,
        "unread_notifications": unread_count,
        "system_mode": storage.mode,
        "default_date": future_date_str(2),
        "default_checkout": future_date_str(4),
    }


def calculate_fare(
    listing: dict[str, Any],
    passengers: int,
    room_type: str = "",
    nights: int = 1,
    promo_code: str = "",
) -> dict[str, Any]:
    unit_price = float(listing.get("price", 0))
    mode = listing.get("mode")

    if mode == "hotel":
        room_delta = 0.0
        for rt in listing.get("room_types", []):
            if rt.get("name", "").lower() == room_type.lower():
                room_delta = float(rt.get("delta", 0))
                break
        rooms = max(1, (passengers + 1) // 2)
        base_fare = round((unit_price + room_delta) * max(1, nights) * rooms)
    else:
        base_fare = round(unit_price * max(1, passengers))

    taxes = round(base_fare * 0.12)
    discount = 0
    applied_promo = ""
    code = promo_code.strip().upper()
    if code and code in PROMO_CODES:
        rule = PROMO_CODES[code]
        if base_fare >= rule["min_amount"]:
            if rule["type"] == "percent":
                discount = min(
                    round(base_fare * rule["value"] / 100), rule["max_discount"]
                )
            else:
                discount = min(int(rule["value"]), rule["max_discount"])
            applied_promo = code

    total = max(0, base_fare + taxes - discount)
    return {
        "base_fare": base_fare,
        "taxes": taxes,
        "discount": discount,
        "promo_code": applied_promo,
        "total_amount": total,
    }


def parse_duration_minutes(duration: str) -> int:
    hours = re.search(r"(\d+)\s*h", duration or "")
    mins = re.search(r"(\d+)\s*m", duration or "")
    total = 0
    if hours:
        total += int(hours.group(1)) * 60
    if mins:
        total += int(mins.group(1))
    return total or 9999


def calculate_refund(booking: dict[str, Any]) -> tuple[int, str]:
    total = int(round(float(booking.get("total_amount", 0))))
    travel_date_str = booking.get("travel_date", "")
    try:
        travel_date = dt.date.fromisoformat(travel_date_str)
        days_left = (travel_date - dt.date.today()).days
    except ValueError:
        days_left = 2

    if days_left >= 2:
        pct, label = 0.90, "90% refund (48+ hrs before departure)"
    elif days_left >= 1:
        pct, label = 0.75, "75% refund (24–48 hrs before departure)"
    elif days_left == 0:
        pct, label = 0.50, "50% same-day cancellation refund"
    else:
        pct, label = 0.25, "25% late cancellation refund"

    return int(round(total * pct)), label


def is_valid_iso_date(date_str: str) -> bool:
    try:
        dt.date.fromisoformat(date_str)
        return True
    except (ValueError, TypeError):
        return False


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------
@app.errorhandler(404)
def handle_404(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Resource not found."}), 404
    return render_template("index.html", destinations=DESTINATIONS, featured_listings=storage.list_listings()[:6], not_found_message="The page you requested could not be found."), 404


@app.errorhandler(500)
def handle_500(err):
    logger.exception("Unhandled server error: %s", err)
    if request.path.startswith("/api/"):
        return jsonify({"error": "Internal server error. Please try again."}), 500
    return "An unexpected error occurred.", 500


# ---------------------------------------------------------------------------
# HTML Page Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    listings = storage.list_listings()
    # Pick balanced featured deals across all 4 modes
    featured = []
    for m in VALID_MODES:
        mode_items = [i for i in listings if i["mode"] == m]
        featured.extend(mode_items[:2])
    return render_template(
        "index.html",
        destinations=DESTINATIONS,
        featured_listings=featured,
        promos=list(PROMO_CODES.values()),
    )


@app.route("/search")
def search_page():
    mode = request.args.get("mode", "all").lower()
    if mode != "all" and mode not in VALID_MODES:
        mode = "all"
    cities = sorted(
        {
            city
            for item in storage.list_listings()
            for city in (item.get("origin", ""), item.get("destination", ""))
            if city
        }
    )
    return render_template(
        "search.html",
        initial_mode=mode,
        initial_origin=request.args.get("origin", ""),
        initial_destination=request.args.get("destination", ""),
        initial_date=request.args.get("date", future_date_str(2)),
        initial_checkout=request.args.get("checkout", future_date_str(4)),
        initial_guests=request.args.get("guests", "1"),
        cities=cities,
    )


@app.route("/book/<listing_id>")
def booking_page(listing_id: str):
    listing = storage.get_listing(listing_id)
    if not listing:
        return redirect(url_for("search_page"))
    travel_date = request.args.get("date", listing.get("date", future_date_str(2)))
    if not is_valid_iso_date(travel_date):
        travel_date = future_date_str(2)
    checkout_date = request.args.get("checkout", future_date_str(4))
    if not is_valid_iso_date(checkout_date):
        checkout_date = future_date_str(4)
    guests = max(1, min(6, int(request.args.get("guests", 1) or 1)))
    booked_seats = storage.get_booked_seats(listing_id, travel_date)
    return render_template(
        "booking.html",
        listing=listing,
        travel_date=travel_date,
        checkout_date=checkout_date,
        guests=guests,
        booked_seats=booked_seats,
        promos=list(PROMO_CODES.values()),
    )


@app.route("/bookings")
def bookings_page():
    if not get_current_user():
        return redirect(url_for("auth_page", next="/bookings"))
    tab = request.args.get("tab", "trips")
    return render_template("bookings.html", active_tab=tab)


@app.route("/auth")
@app.route("/login")
@app.route("/register")
def auth_page():
    if get_current_user():
        return redirect(url_for("bookings_page"))
    default_tab = "register" if request.path == "/register" else request.args.get("tab", "login")
    return render_template(
        "auth.html",
        default_tab=default_tab,
        next_url=request.args.get("next", "/"),
    )


@app.route("/profile")
def profile_page():
    if not get_current_user():
        return redirect(url_for("auth_page", next="/profile"))
    return render_template("profile.html")


@app.route("/admin")
def admin_page():
    user = get_current_user()
    if not user:
        return redirect(url_for("auth_page", next="/admin"))
    if user.get("role") != "admin":
        return redirect(url_for("bookings_page"))
    return render_template("admin.html", aws_status=storage.status_summary())


# ---------------------------------------------------------------------------
# System & Health APIs
# ---------------------------------------------------------------------------
@app.route("/favicon.ico")
def favicon():
    return ("", 204)


@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify(
        {
            "status": "healthy",
            "app": "Travel Go",
            "mode": storage.mode,
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/api/status", methods=["GET"])
def api_status():
    return jsonify(storage.status_summary())


@app.route("/api/destinations", methods=["GET"])
def api_destinations():
    return jsonify({"destinations": DESTINATIONS, "promos": list(PROMO_CODES.values())})


# ---------------------------------------------------------------------------
# Auth & Profile APIs
# ---------------------------------------------------------------------------
@app.route("/api/auth/register", methods=["POST"])
def api_register():
    payload = request.get_json(silent=True) or {}
    full_name = str(payload.get("full_name", "")).strip()
    email = str(payload.get("email", "")).strip().lower()
    password = str(payload.get("password", ""))
    phone = str(payload.get("phone", "")).strip()
    city = str(payload.get("city", "")).strip() or "Mumbai"
    sns_subscribed = bool(payload.get("sns_subscribed", True))

    if len(full_name) < 2:
        return jsonify({"error": "Please enter your full name (at least 2 characters)."}), 400
    if not VALID_EMAIL_RE.match(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400
    if phone and not VALID_PHONE_RE.match(phone):
        return jsonify({"error": "Please enter a valid phone number."}), 400

    if storage.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user = {
        "user_id": f"usr-{uuid.uuid4().hex[:10]}",
        "full_name": full_name,
        "email": email,
        "password_hash": generate_password_hash(password),
        "phone": phone,
        "city": city,
        "role": "user",
        "sns_subscribed": sns_subscribed,
        "created_at": utc_now_iso(),
    }

    try:
        storage.create_user(user)
    except ClientError as exc:
        logger.error("DynamoDB create_user failed: %s", exc)
        return jsonify({"error": "Unable to register account right now."}), 500

    session["user_id"] = user["user_id"]

    notification = storage.send_notification(
        user_id=user["user_id"],
        recipient_email=user["email"],
        event_type="WELCOME",
        subject="Welcome to Travel Go — Real-Time Alerts Activated",
        message=(
            f"Hi {full_name}, welcome to Travel Go! You can now search and book "
            "flights, trains, buses, and hotels in one place. "
            "Use promo code TRAVELGO10 for 10% off your first booking."
        ),
        sns_enabled_for_user=sns_subscribed,
    )

    return (
        jsonify(
            {
                "message": "Account created successfully.",
                "user": sanitize_user(user),
                "notification": notification,
            }
        ),
        201,
    )


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    payload = request.get_json(silent=True) or {}
    email = str(payload.get("email", "")).strip().lower()
    password = str(payload.get("password", ""))

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = storage.get_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_id"] = user["user_id"]
    return jsonify({"message": "Signed in successfully.", "user": sanitize_user(user)})


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


@app.route("/api/auth/me", methods=["GET"])
def api_me():
    user = get_current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None}), 200
    notifs = storage.list_notifications(user_id=user["user_id"])
    unread = sum(1 for n in notifs if not n.get("is_read"))
    return jsonify(
        {
            "authenticated": True,
            "user": sanitize_user(user),
            "unread_notifications": unread,
        }
    )


@app.route("/api/profile", methods=["PUT"])
@login_required
def api_update_profile():
    user = get_current_user()
    payload = request.get_json(silent=True) or {}

    updates: dict[str, Any] = {}
    if "full_name" in payload:
        name = str(payload["full_name"]).strip()
        if len(name) < 2:
            return jsonify({"error": "Full name must be at least 2 characters."}), 400
        updates["full_name"] = name
    if "phone" in payload:
        phone = str(payload["phone"]).strip()
        if phone and not VALID_PHONE_RE.match(phone):
            return jsonify({"error": "Please enter a valid phone number."}), 400
        updates["phone"] = phone
    if "city" in payload:
        updates["city"] = str(payload["city"]).strip() or user.get("city", "Mumbai")
    if "sns_subscribed" in payload:
        updates["sns_subscribed"] = bool(payload["sns_subscribed"])

    updated = storage.update_user(user["user_id"], updates)
    return jsonify({"message": "Profile updated successfully.", "user": sanitize_user(updated)})


# ---------------------------------------------------------------------------
# Listings & Search APIs
# ---------------------------------------------------------------------------
@app.route("/api/listings", methods=["GET"])
def api_list_listings():
    mode = request.args.get("mode", "all").strip().lower()
    origin = request.args.get("origin", "").strip().lower()
    destination = request.args.get("destination", "").strip().lower()
    query = request.args.get("q", "").strip().lower()
    category = request.args.get("category", "").strip().lower()
    sort_by = request.args.get("sort", "recommended").strip().lower()
    min_rating_raw = request.args.get("min_rating", "").strip()
    max_price_raw = request.args.get("max_price", "").strip()
    guests = max(1, int(request.args.get("guests", 1) or 1))

    items = storage.list_listings(mode if mode in VALID_MODES else None)

    filtered = []
    for item in items:
        item_mode = item.get("mode", "")
        if mode != "all" and mode in VALID_MODES and item_mode != mode:
            continue
        if origin and item_mode != "hotel":
            if origin not in item.get("origin", "").lower():
                continue
        if destination:
            dest_match = (
                destination in item.get("destination", "").lower()
                or destination in item.get("location_detail", "").lower()
                or destination in item.get("title", "").lower()
            )
            if not dest_match:
                continue
        if query:
            haystack = " ".join(
                [
                    item.get("title", ""),
                    item.get("operator", ""),
                    item.get("origin", ""),
                    item.get("destination", ""),
                    item.get("code", ""),
                    item.get("category", ""),
                ]
            ).lower()
            if query not in haystack:
                continue
        if category and category != "all":
            if category not in item.get("category", "").lower():
                continue
        if max_price_raw:
            try:
                if float(item.get("price", 0)) > float(max_price_raw):
                    continue
            except ValueError:
                pass
        if min_rating_raw:
            try:
                if float(item.get("rating", 0)) < float(min_rating_raw):
                    continue
            except ValueError:
                pass
        if int(item.get("seats_available", 0)) < (1 if item_mode == "hotel" else guests):
            continue
        filtered.append(item)

    if sort_by == "price_asc":
        filtered.sort(key=lambda x: float(x.get("price", 0)))
    elif sort_by == "price_desc":
        filtered.sort(key=lambda x: float(x.get("price", 0)), reverse=True)
    elif sort_by == "rating":
        filtered.sort(key=lambda x: float(x.get("rating", 0)), reverse=True)
    elif sort_by == "duration":
        filtered.sort(key=lambda x: parse_duration_minutes(x.get("duration", "")))
    else:
        filtered.sort(
            key=lambda x: (
                float(x.get("rating", 0)) * 100
                + min(int(x.get("reviews_count", 0)), 500) / 10
            ),
            reverse=True,
        )

    return jsonify(
        {
            "count": len(filtered),
            "listings": filtered,
            "mode": mode,
            "storage_mode": storage.mode,
        }
    )


@app.route("/api/listings/<listing_id>", methods=["GET"])
def api_get_listing(listing_id: str):
    item = storage.get_listing(listing_id)
    if not item:
        return jsonify({"error": "Listing not found."}), 404
    travel_date = request.args.get("date", item.get("date", future_date_str(2)))
    booked_seats = storage.get_booked_seats(listing_id, travel_date)
    return jsonify({"listing": item, "booked_seats": booked_seats})


@app.route("/api/listings", methods=["POST"])
@admin_required
def api_create_listing():
    payload = request.get_json(silent=True) or {}
    mode = str(payload.get("mode", "")).strip().lower()
    if mode not in VALID_MODES:
        return jsonify({"error": "Mode must be one of flight, train, bus, or hotel."}), 400

    title = str(payload.get("title", "")).strip()
    operator = str(payload.get("operator", "")).strip()
    origin = str(payload.get("origin", "")).strip()
    destination = str(payload.get("destination", "")).strip()

    if not title or not operator or not destination:
        return jsonify({"error": "Title, operator, and destination are required."}), 400
    if mode != "hotel" and not origin:
        return jsonify({"error": "Origin city is required for transport listings."}), 400
    if mode == "hotel" and not origin:
        origin = destination

    try:
        price = float(payload.get("price", 0))
        total_seats = int(payload.get("total_seats", 30))
        rating = float(payload.get("rating", 4.6))
    except (ValueError, TypeError):
        return jsonify({"error": "Price, capacity, and rating must be valid numbers."}), 400

    if price <= 0 or total_seats <= 0:
        return jsonify({"error": "Price and total seats/rooms must be greater than zero."}), 400

    prefix = {"flight": "FLT", "train": "TRN", "bus": "BUS", "hotel": "HTL"}[mode]
    listing_id = f"{prefix}-{secrets.token_hex(2).upper()}"
    default_images = {
        "flight": "/static/images/hero-coast.jpg",
        "train": "/static/images/dest-shimla.jpg",
        "bus": "/static/images/bus-highway.jpg",
        "hotel": "/static/images/hotel-resort.jpg",
    }

    amenities_raw = payload.get("amenities", [])
    if isinstance(amenities_raw, str):
        amenities = [a.strip() for a in amenities_raw.split(",") if a.strip()]
    else:
        amenities = [str(a).strip() for a in amenities_raw if str(a).strip()]

    listing = {
        "listing_id": listing_id,
        "mode": mode,
        "title": title,
        "operator": operator,
        "code": str(payload.get("code", listing_id)).strip(),
        "origin": origin,
        "destination": destination,
        "departure_time": str(payload.get("departure_time", "09:00" if mode != "hotel" else "14:00 Check-in")).strip(),
        "arrival_time": str(payload.get("arrival_time", "12:00" if mode != "hotel" else "11:00 Check-out")).strip(),
        "duration": str(payload.get("duration", "Per night" if mode == "hotel" else "3h 00m")).strip(),
        "date": str(payload.get("date", future_date_str(2))).strip() or future_date_str(2),
        "price": round(price),
        "seats_available": total_seats,
        "total_seats": total_seats,
        "category": str(payload.get("category", "Standard")).strip() or "Standard",
        "rating": min(5.0, max(1.0, round(rating, 1))),
        "reviews_count": 12,
        "stops": str(payload.get("stops", "Non-stop" if mode == "flight" else "City Centre")).strip(),
        "amenities": amenities or ["Instant Confirmation", "SNS E-Ticket"],
        "image": str(payload.get("image", "")).strip() or default_images[mode],
        "badge": str(payload.get("badge", "New")).strip(),
        "cancellation_policy": str(
            payload.get("cancellation_policy", "85% refund up to 24 hrs before departure")
        ).strip(),
        "location_detail": str(payload.get("location_detail", f"{origin} → {destination}")).strip(),
    }
    if mode == "hotel":
        listing["room_types"] = [
            {"name": "Standard Room", "delta": 0},
            {"name": "Deluxe Suite", "delta": 2000},
        ]

    storage.create_listing(listing)
    return jsonify({"message": "Listing created.", "listing": listing}), 201


@app.route("/api/listings/<listing_id>", methods=["PUT"])
@admin_required
def api_update_listing(listing_id: str):
    existing = storage.get_listing(listing_id)
    if not existing:
        return jsonify({"error": "Listing not found."}), 404

    payload = request.get_json(silent=True) or {}
    allowed_fields = {
        "title",
        "operator",
        "code",
        "origin",
        "destination",
        "departure_time",
        "arrival_time",
        "duration",
        "date",
        "category",
        "stops",
        "badge",
        "cancellation_policy",
        "location_detail",
    }
    updates: dict[str, Any] = {
        k: str(v).strip() for k, v in payload.items() if k in allowed_fields
    }
    if "price" in payload:
        try:
            price = float(payload["price"])
            if price <= 0:
                raise ValueError()
            updates["price"] = round(price)
        except (ValueError, TypeError):
            return jsonify({"error": "Price must be a positive number."}), 400
    if "seats_available" in payload:
        try:
            seats = int(payload["seats_available"])
            if seats < 0:
                raise ValueError()
            updates["seats_available"] = seats
            updates["total_seats"] = max(seats, int(existing.get("total_seats", seats)))
        except (ValueError, TypeError):
            return jsonify({"error": "Available seats must be a non-negative integer."}), 400
    if "amenities" in payload:
        raw = payload["amenities"]
        if isinstance(raw, str):
            updates["amenities"] = [a.strip() for a in raw.split(",") if a.strip()]
        elif isinstance(raw, list):
            updates["amenities"] = [str(a).strip() for a in raw if str(a).strip()]

    updated = storage.update_listing(listing_id, updates)
    return jsonify({"message": "Listing updated.", "listing": updated})


@app.route("/api/listings/<listing_id>", methods=["DELETE"])
@admin_required
def api_delete_listing(listing_id: str):
    deleted = storage.delete_listing(listing_id)
    if not deleted:
        return jsonify({"error": "Listing not found."}), 404
    return jsonify({"message": "Listing deleted."})


# ---------------------------------------------------------------------------
# Promo Code Validation
# ---------------------------------------------------------------------------
@app.route("/api/promos/validate", methods=["POST"])
def api_validate_promo():
    payload = request.get_json(silent=True) or {}
    listing_id = str(payload.get("listing_id", "")).strip()
    promo_code = str(payload.get("promo_code", "")).strip().upper()
    passengers = max(1, min(6, int(payload.get("passengers", 1) or 1)))
    room_type = str(payload.get("room_type", "")).strip()
    nights = max(1, min(30, int(payload.get("nights", 1) or 1)))

    listing = storage.get_listing(listing_id)
    if not listing:
        return jsonify({"error": "Listing not found."}), 404
    if promo_code not in PROMO_CODES:
        return jsonify({"error": f"Promo code '{promo_code}' is invalid or expired."}), 400

    fare = calculate_fare(listing, passengers, room_type, nights, promo_code)
    if fare["discount"] == 0:
        min_amt = PROMO_CODES[promo_code]["min_amount"]
        return (
            jsonify(
                {
                    "error": f"Code {promo_code} requires a minimum base fare of ₹{min_amt:,}."
                }
            ),
            400,
        )
    return jsonify(
        {
            "valid": True,
            "message": f"Promo {promo_code} applied! You saved ₹{fare['discount']:,}.",
            "fare": fare,
        }
    )


# ---------------------------------------------------------------------------
# Bookings CRUD + SNS Alerts
# ---------------------------------------------------------------------------
@app.route("/api/bookings", methods=["GET"])
@login_required
def api_list_bookings():
    user = get_current_user()
    scope = request.args.get("scope", "mine")
    mode_filter = request.args.get("mode", "all").lower()
    status_filter = request.args.get("status", "all").upper()

    if scope == "all" and user.get("role") == "admin":
        bookings = storage.list_bookings()
    else:
        bookings = storage.list_bookings(user_id=user["user_id"])

    if mode_filter in VALID_MODES:
        bookings = [b for b in bookings if b.get("mode") == mode_filter]
    if status_filter in ("CONFIRMED", "CANCELLED"):
        bookings = [b for b in bookings if b.get("status") == status_filter]

    return jsonify({"count": len(bookings), "bookings": bookings})


@app.route("/api/bookings/<booking_id>", methods=["GET"])
@login_required
def api_get_booking(booking_id: str):
    user = get_current_user()
    booking = storage.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    if booking["user_id"] != user["user_id"] and user.get("role") != "admin":
        return jsonify({"error": "Access denied."}), 403
    return jsonify({"booking": booking})


@app.route("/api/bookings", methods=["POST"])
@login_required
def api_create_booking():
    user = get_current_user()
    payload = request.get_json(silent=True) or {}

    listing_id = str(payload.get("listing_id", "")).strip()
    listing = storage.get_listing(listing_id)
    if not listing:
        return jsonify({"error": "Selected travel option no longer exists."}), 404

    mode = listing["mode"]
    travel_date = str(payload.get("travel_date", "")).strip()
    if not is_valid_iso_date(travel_date):
        return jsonify({"error": "Please select a valid travel / check-in date."}), 400
    if dt.date.fromisoformat(travel_date) < dt.date.today():
        return jsonify({"error": "Travel date cannot be in the past."}), 400

    check_out_date = str(payload.get("check_out_date", "")).strip()
    nights = 1
    if mode == "hotel":
        if not is_valid_iso_date(check_out_date):
            return jsonify({"error": "Please select a valid check-out date."}), 400
        d_in = dt.date.fromisoformat(travel_date)
        d_out = dt.date.fromisoformat(check_out_date)
        nights = (d_out - d_in).days
        if nights < 1:
            return jsonify({"error": "Check-out date must be after check-in date."}), 400

    passenger_details_raw = payload.get("passenger_details", [])
    if not isinstance(passenger_details_raw, list) or len(passenger_details_raw) == 0:
        return jsonify({"error": "Please provide at least one traveller / guest."}), 400

    passengers = len(passenger_details_raw)
    if passengers > 6:
        return jsonify({"error": "Maximum 6 travellers per booking."}), 400

    cleaned_passengers = []
    for idx, p in enumerate(passenger_details_raw):
        name = str(p.get("name", "")).strip()
        if len(name) < 2:
            return jsonify({"error": f"Please enter a valid name for traveller #{idx + 1}."}), 400
        try:
            age = int(p.get("age", 25))
            if age < 1 or age > 110:
                raise ValueError()
        except (ValueError, TypeError):
            return jsonify({"error": f"Please enter a valid age for traveller #{idx + 1}."}), 400
        cleaned_passengers.append(
            {
                "name": name,
                "age": age,
                "gender": str(p.get("gender", "Other")).strip() or "Other",
                "seat": str(p.get("seat", "")).strip(),
            }
        )

    contact_phone = str(payload.get("contact_phone", "") or user.get("phone", "")).strip()
    if contact_phone and not VALID_PHONE_RE.match(contact_phone):
        return jsonify({"error": "Please enter a valid contact phone number."}), 400

    room_type = str(payload.get("room_type", "")).strip()
    if mode == "hotel":
        room_names = [rt["name"] for rt in listing.get("room_types", [])]
        if room_names and room_type not in room_names:
            room_type = room_names[0]
        rooms_needed = max(1, (passengers + 1) // 2)
        selected_seats = [room_type] * rooms_needed
        inventory_delta = -rooms_needed
    else:
        room_type = listing.get("category", "Standard")
        selected_seats = [
            str(s).strip().upper() for s in payload.get("selected_seats", []) if str(s).strip()
        ]
        if len(selected_seats) != passengers:
            return (
                jsonify(
                    {
                        "error": f"Please select exactly {passengers} seat(s) before confirming."
                    }
                ),
                400,
            )
        if len(set(selected_seats)) != len(selected_seats):
            return jsonify({"error": "Duplicate seats selected. Pick distinct seats."}), 400

        taken = set(storage.get_booked_seats(listing_id, travel_date))
        conflicts = sorted(taken.intersection(selected_seats))
        if conflicts:
            return (
                jsonify(
                    {
                        "error": f"Seat(s) {', '.join(conflicts)} were just booked. Please choose different seats."
                    }
                ),
                409,
            )
        for idx, seat in enumerate(selected_seats):
            cleaned_passengers[idx]["seat"] = seat
        inventory_delta = -passengers

    # Check & decrement inventory atomically
    if not storage.adjust_listing_inventory(listing_id, inventory_delta):
        return (
            jsonify({"error": "Not enough seats/rooms available for this selection."}),
            409,
        )

    promo_code = str(payload.get("promo_code", "")).strip().upper()
    fare = calculate_fare(listing, passengers, room_type, nights, promo_code)
    now = utc_now_iso()
    booking_id = generate_booking_id()

    booking = {
        "booking_id": booking_id,
        "user_id": user["user_id"],
        "user_email": user["email"],
        "listing_id": listing_id,
        "mode": mode,
        "title": listing["title"],
        "operator": listing["operator"],
        "code": listing["code"],
        "origin": listing["origin"],
        "destination": listing["destination"],
        "travel_date": travel_date,
        "check_out_date": check_out_date if mode == "hotel" else "",
        "departure_time": listing["departure_time"],
        "arrival_time": listing["arrival_time"],
        "passengers": passengers,
        "passenger_details": cleaned_passengers,
        "selected_seats": selected_seats,
        "room_type": room_type,
        "contact_phone": contact_phone,
        "base_fare": fare["base_fare"],
        "taxes": fare["taxes"],
        "discount": fare["discount"],
        "promo_code": fare["promo_code"],
        "total_amount": fare["total_amount"],
        "refund_amount": 0,
        "status": "CONFIRMED",
        "special_request": str(payload.get("special_request", "")).strip()[:300],
        "created_at": now,
        "updated_at": now,
        "cancelled_at": "",
    }

    try:
        storage.create_booking(booking)
    except Exception as exc:
        # Roll back inventory if DynamoDB write fails
        storage.adjust_listing_inventory(listing_id, abs(inventory_delta))
        logger.error("Booking creation failed: %s", exc)
        return jsonify({"error": "Could not save booking. Please try again."}), 500

    route_label = (
        f"{listing['destination']} ({nights} night{'s' if nights > 1 else ''})"
        if mode == "hotel"
        else f"{listing['origin']} → {listing['destination']}"
    )
    notification = storage.send_notification(
        user_id=user["user_id"],
        recipient_email=user["email"],
        booking_id=booking_id,
        event_type="BOOKING_CONFIRMED",
        subject=f"Booking Confirmed ({booking_id}): {listing['title']}",
        message=(
            f"Hi {user['full_name']}, your {mode} booking {booking_id} with "
            f"{listing['operator']} ({route_label}) on {travel_date} is confirmed. "
            f"Selection: {', '.join(selected_seats)}. Total paid: ₹{fare['total_amount']:,}."
        ),
        sns_enabled_for_user=bool(user.get("sns_subscribed", True)),
    )

    return (
        jsonify(
            {
                "message": f"Booking {booking_id} confirmed! Instant alert sent.",
                "booking": booking,
                "notification": notification,
            }
        ),
        201,
    )


@app.route("/api/bookings/<booking_id>", methods=["PUT"])
@login_required
def api_update_booking(booking_id: str):
    user = get_current_user()
    booking = storage.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    if booking["user_id"] != user["user_id"] and user.get("role") != "admin":
        return jsonify({"error": "Access denied."}), 403
    if booking.get("status") != "CONFIRMED":
        return jsonify({"error": "Only confirmed bookings can be modified."}), 400

    payload = request.get_json(silent=True) or {}
    updates: dict[str, Any] = {"updated_at": utc_now_iso()}

    if "travel_date" in payload:
        new_date = str(payload["travel_date"]).strip()
        if not is_valid_iso_date(new_date) or dt.date.fromisoformat(new_date) < dt.date.today():
            return jsonify({"error": "Please select a valid upcoming date."}), 400
        updates["travel_date"] = new_date
    if "contact_phone" in payload:
        phone = str(payload["contact_phone"]).strip()
        if phone and not VALID_PHONE_RE.match(phone):
            return jsonify({"error": "Invalid phone number format."}), 400
        updates["contact_phone"] = phone
    if "special_request" in payload:
        updates["special_request"] = str(payload["special_request"]).strip()[:300]

    updated = storage.update_booking(booking["user_id"], booking_id, updates)
    notification = storage.send_notification(
        user_id=booking["user_id"],
        recipient_email=booking["user_email"],
        booking_id=booking_id,
        event_type="BOOKING_UPDATED",
        subject=f"Booking Updated ({booking_id}): {booking['title']}",
        message=(
            f"Your booking {booking_id} ({booking['title']}) has been updated. "
            f"Travel date: {updated['travel_date']}. "
            f"Special request: {updated.get('special_request') or 'None'}."
        ),
        sns_enabled_for_user=bool(user.get("sns_subscribed", True)),
    )

    return jsonify(
        {
            "message": "Booking updated and confirmation alert sent.",
            "booking": updated,
            "notification": notification,
        }
    )


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def api_cancel_booking(booking_id: str):
    user = get_current_user()
    booking = storage.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    if booking["user_id"] != user["user_id"] and user.get("role") != "admin":
        return jsonify({"error": "Access denied."}), 403
    if booking.get("status") == "CANCELLED":
        return jsonify({"error": "This booking is already cancelled."}), 400

    refund_amount, refund_label = calculate_refund(booking)
    now = utc_now_iso()
    updated = storage.update_booking(
        booking["user_id"],
        booking_id,
        {
            "status": "CANCELLED",
            "refund_amount": refund_amount,
            "refund_policy_applied": refund_label,
            "cancelled_at": now,
            "updated_at": now,
        },
    )

    # Restore seats/rooms back to listing inventory
    restore_count = (
        len(booking.get("selected_seats", []))
        if booking.get("mode") == "hotel"
        else int(booking.get("passengers", 1))
    )
    storage.adjust_listing_inventory(booking["listing_id"], max(1, restore_count))

    notification = storage.send_notification(
        user_id=booking["user_id"],
        recipient_email=booking["user_email"],
        booking_id=booking_id,
        event_type="BOOKING_CANCELLED",
        subject=f"Booking Cancelled ({booking_id}): Refund ₹{refund_amount:,}",
        message=(
            f"Your {booking['mode']} booking {booking_id} ({booking['title']}) "
            f"for {booking['travel_date']} has been cancelled. "
            f"Estimated refund: ₹{refund_amount:,} ({refund_label}). "
            "Refund will reflect within 5–7 business days."
        ),
        sns_enabled_for_user=True,
    )

    return jsonify(
        {
            "message": f"Booking {booking_id} cancelled. Estimated refund: ₹{refund_amount:,}.",
            "booking": updated,
            "notification": notification,
        }
    )


@app.route("/api/bookings/<booking_id>", methods=["DELETE"])
@login_required
def api_delete_booking(booking_id: str):
    user = get_current_user()
    booking = storage.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    if booking["user_id"] != user["user_id"] and user.get("role") != "admin":
        return jsonify({"error": "Access denied."}), 403
    if booking.get("status") != "CANCELLED" and user.get("role") != "admin":
        return jsonify({"error": "Cancel the booking first before deleting its record."}), 400

    storage.delete_booking(booking["user_id"], booking_id)
    return jsonify({"message": f"Booking record {booking_id} removed."})


# ---------------------------------------------------------------------------
# Notifications (SNS) APIs
# ---------------------------------------------------------------------------
@app.route("/api/notifications", methods=["GET"])
@login_required
def api_notifications():
    user = get_current_user()
    scope = request.args.get("scope", "mine")
    if scope == "all" and user.get("role") == "admin":
        items = storage.list_notifications()
    else:
        items = storage.list_notifications(user_id=user["user_id"])
    unread = sum(1 for n in items if not n.get("is_read"))
    return jsonify({"notifications": items, "unread_count": unread})


@app.route("/api/notifications/<notification_id>/read", methods=["POST"])
@login_required
def api_mark_read(notification_id: str):
    user = get_current_user()
    storage.mark_notification_read(user["user_id"], notification_id)
    return jsonify({"message": "Marked as read."})


@app.route("/api/notifications/read-all", methods=["POST"])
@login_required
def api_mark_all_read():
    user = get_current_user()
    updated = storage.mark_all_notifications_read(user["user_id"])
    return jsonify({"message": f"Marked {updated} notification(s) as read.", "updated": updated})


@app.route("/api/admin/sns/broadcast", methods=["POST"])
@admin_required
def api_admin_broadcast():
    payload = request.get_json(silent=True) or {}
    subject = str(payload.get("subject", "")).strip()
    message = str(payload.get("message", "")).strip()
    if len(subject) < 4 or len(message) < 8:
        return jsonify({"error": "Please enter both an alert subject and message."}), 400

    users = storage.list_users()
    sent = []
    for u in users:
        if u.get("sns_subscribed", True):
            rec = storage.send_notification(
                user_id=u["user_id"],
                recipient_email=u["email"],
                event_type="TRAVEL_ADVISORY",
                subject=subject,
                message=message,
                sns_enabled_for_user=True,
            )
            sent.append(rec)

    return jsonify(
        {
            "message": f"Advisory dispatched to {len(sent)} subscribed traveller(s) via "
            + ("Amazon SNS." if storage.mode == "aws" else "Local SNS Simulator."),
            "dispatched": len(sent),
        }
    )


# ---------------------------------------------------------------------------
# Admin Analytics API
# ---------------------------------------------------------------------------
@app.route("/api/admin/stats", methods=["GET"])
@admin_required
def api_admin_stats():
    listings = storage.list_listings()
    bookings = storage.list_bookings()
    users = storage.list_users()
    notifications = storage.list_notifications()

    confirmed = [b for b in bookings if b.get("status") == "CONFIRMED"]
    cancelled = [b for b in bookings if b.get("status") == "CANCELLED"]
    revenue = sum(int(round(float(b.get("total_amount", 0)))) for b in confirmed)
    refunds = sum(int(round(float(b.get("refund_amount", 0)))) for b in cancelled)
    cancel_rate = round((len(cancelled) / len(bookings)) * 100, 1) if bookings else 0.0

    by_mode = {m: 0 for m in VALID_MODES}
    for b in bookings:
        if b.get("mode") in by_mode:
            by_mode[b["mode"]] += 1

    return jsonify(
        {
            "total_listings": len(listings),
            "total_bookings": len(bookings),
            "confirmed_bookings": len(confirmed),
            "cancelled_bookings": len(cancelled),
            "total_users": len(users),
            "total_notifications": len(notifications),
            "gross_revenue": revenue,
            "total_refunds": refunds,
            "net_revenue": max(0, revenue - refunds),
            "cancellation_rate": cancel_rate,
            "bookings_by_mode": by_mode,
            "aws_status": storage.status_summary(),
        }
    )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    debug = os.environ.get("FLASK_DEBUG", "0") == "1"
    logger.info(
        "Launching Travel Go on http://127.0.0.1:%d [mode=%s]", port, storage.mode
    )
    app.run(host="127.0.0.1", port=port, debug=debug)
